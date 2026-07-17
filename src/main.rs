mod admin;
mod config;
mod managed_websocket;
mod memory_log;
mod model;
mod model_catalog;
mod proxy;
mod routing;
mod rules;
mod state;
mod watcher;
mod websocket;

use axum::extract::DefaultBodyLimit;
use axum::routing::{get, post};
use axum::Router;
use config::load_or_create;
use memory_log::MemoryLogLayer;
use state::{build_provider_clients, AppState, RuntimeStore};
use std::env;
use std::error::Error;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock};
use tower_http::services::ServeDir;
use tracing_subscriber::prelude::*;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let config_path = config_path();
    let config = load_or_create(&config_path)?;
    let listen = config.server.listen.clone();
    let web_dir = env::var("MYPROXY_WEB_DIR").unwrap_or_else(|_| config.server.web_dir.clone());
    let max_request_body_bytes = config.server.max_request_body_bytes;
    let management_enabled = !config.management.key.is_empty();

    let runtime = Arc::new(RuntimeStore::new(config.log_limit));
    tracing_subscriber::registry()
        .with(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("myproxyapi=info")),
        )
        .with(tracing_subscriber::fmt::layer())
        .with(MemoryLogLayer::new(runtime.clone()))
        .init();
    runtime
        .reconcile(config.providers.iter().map(|provider| provider.id.as_str()))
        .await;
    let clients = build_provider_clients(&config)
        .map_err(|message| std::io::Error::new(std::io::ErrorKind::InvalidInput, message))?;
    let state = AppState {
        config_path: Arc::new(config_path.clone()),
        config: Arc::new(RwLock::new(config)),
        clients: Arc::new(RwLock::new(clients)),
        model_catalog: Arc::new(model_catalog::ModelCatalogStore::default()),
        config_update_lock: Arc::new(Mutex::new(())),
        runtime,
    };

    watcher::spawn(state.clone())?;
    model_catalog::spawn_full_refresh(state.clone());

    let mut app = Router::new()
        .route("/health", get(admin::health))
        .route("/v1/models", get(model_catalog::list_models))
        .route(
            "/v1/responses",
            get(websocket::responses).post(proxy::responses),
        )
        .route(
            "/responses",
            get(websocket::responses).post(proxy::responses),
        );

    if management_enabled {
        if !PathBuf::from(&web_dir).exists() {
            tracing::warn!(
                web_dir,
                "web directory does not exist; build the Svelte app first"
            );
        }
        app = app
            .route("/api/admin/login", post(admin::login))
            .route("/api/config", get(admin::get_config).put(admin::put_config))
            .route(
                "/api/settings",
                get(admin::get_settings).put(admin::put_settings),
            )
            .route(
                "/api/config-file",
                get(admin::get_raw_config).put(admin::put_raw_config),
            )
            .route("/api/stats", get(admin::get_stats))
            .route("/api/history", get(admin::get_history))
            .route("/api/logs", get(admin::get_logs))
            .route("/api/provider-models", post(admin::fetch_models_from_input))
            .route("/api/provider-test", post(admin::test_provider))
            .route("/api/models/refresh", post(admin::refresh_model_catalog))
            .route("/api/providers/{id}/recover", post(admin::recover_provider))
            .route("/api/providers/{id}/models", post(admin::fetch_models))
            .route("/api/providers/{id}/copy", post(admin::copy_provider))
            .route("/api/providers/{id}/export", get(admin::export_provider))
            .fallback_service(ServeDir::new(&web_dir).append_index_html_on_directories(true));
    }

    let app = app
        .layer(DefaultBodyLimit::max(max_request_body_bytes))
        .with_state(state);
    tracing::info!(
        %listen,
        config = %config_path.display(),
        management_enabled,
        http2 = true,
        "myproxyapi started"
    );
    let listener = tokio::net::TcpListener::bind(&listen).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

fn config_path() -> PathBuf {
    let mut args = env::args().skip(1);
    while let Some(argument) = args.next() {
        if argument == "--config" {
            if let Some(path) = args.next() {
                return PathBuf::from(path);
            }
        }
    }
    env::var_os("MYPROXY_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("config.yml"))
}
