use crate::config::AppConfig;
use crate::state::{build_provider_clients, AppState, ConfigSnapshot};
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::mpsc;

pub fn spawn(state: AppState) -> notify::Result<()> {
    let config_path = absolute_path(state.config_path.as_ref());
    let watch_dir = config_path
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    let (sender, mut receiver) = mpsc::unbounded_channel::<notify::Result<Event>>();
    let mut watcher: RecommendedWatcher = notify::recommended_watcher(move |event| {
        let _ = sender.send(event);
    })?;
    watcher.watch(&watch_dir, RecursiveMode::NonRecursive)?;

    tokio::spawn(async move {
        let _watcher = watcher;
        while let Some(event) = receiver.recv().await {
            let event = match event {
                Ok(event) => event,
                Err(error) => {
                    tracing::warn!(%error, "config watcher error");
                    continue;
                }
            };
            if !is_relevant(&event, &config_path) {
                continue;
            }

            tokio::time::sleep(Duration::from_millis(60)).await;
            while receiver.try_recv().is_ok() {}
            reload(&state).await;
        }
    });
    Ok(())
}

async fn reload(state: &AppState) {
    let _guard = state.config_update_lock.lock().await;
    let content = match tokio::fs::read_to_string(state.config_path.as_ref()).await {
        Ok(content) => content,
        Err(error) => {
            tracing::warn!(%error, "config hot reload read failed");
            return;
        }
    };
    let mut next = match serde_yaml::from_str::<AppConfig>(&content) {
        Ok(config) => config,
        Err(error) => {
            tracing::warn!(%error, "config hot reload parse failed; keeping previous config");
            return;
        }
    };
    let repaired = next.repair_rule_value_shapes();
    if let Err(error) = next.validate() {
        tracing::warn!(%error, "config hot reload validation failed; keeping previous config");
        return;
    }
    if repaired {
        if let Err(error) =
            crate::config::save_atomic_async(state.config_path.as_ref(), &next).await
        {
            tracing::warn!(%error, "failed to persist repaired config; keeping previous config");
            return;
        }
        tracing::warn!("repaired invalid retry rule value shapes in config file");
    }
    let previous_snapshot = state.snapshot();
    let previous = &previous_snapshot.config;
    if serde_yaml::to_string(previous).ok() == serde_yaml::to_string(&next).ok() {
        return;
    }
    let clients = match build_provider_clients(&next) {
        Ok(clients) => clients,
        Err(error) => {
            tracing::warn!(%error, "config hot reload client rebuild failed; keeping previous config");
            return;
        }
    };
    state
        .runtime
        .reconcile(next.providers.iter().map(|provider| provider.id.as_str()))
        .await;
    state.runtime.set_log_limit(next.log_limit);
    state
        .runtime
        .configure_debug_capture(next.debug.capture_messages, next.debug.message_limit)
        .await;
    let next_snapshot = std::sync::Arc::new(ConfigSnapshot::new(next, clients));
    state.snapshot.store(next_snapshot.clone());
    crate::priority::recompute_after_config_change(state, previous).await;
    crate::model_catalog::spawn_incremental_refresh(
        state.clone(),
        previous_snapshot.clone(),
        next_snapshot.clone(),
    );
    crate::extractor::spawn_incremental_refresh(
        state.clone(),
        previous_snapshot.clone(),
        next_snapshot.clone(),
    );

    if previous.server.listen != next_snapshot.config.server.listen
        || previous.server.web_dir != next_snapshot.config.server.web_dir
    {
        tracing::warn!(
            "server.listen or server.web_dir changed; restart required for those fields"
        );
    }
    if previous.management.key.is_empty() != next_snapshot.config.management.key.is_empty() {
        tracing::warn!(
            "management enable/disable state changed; restart required for Web UI routes"
        );
    }
    tracing::info!("config hot reloaded");
}

fn is_relevant(event: &Event, config_path: &Path) -> bool {
    if matches!(event.kind, EventKind::Access(_)) {
        return false;
    }
    event
        .paths
        .iter()
        .map(|path| absolute_path(path))
        .any(|path| path == config_path)
}

fn absolute_path(path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    }
}
