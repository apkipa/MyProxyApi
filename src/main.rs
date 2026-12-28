mod admin;
mod config;
mod debug_capture;
mod extractor;
mod javascript;
mod managed_websocket;
mod management_auth;
mod memory_log;
mod model;
mod model_catalog;
mod priority;
mod proxy;
mod response_event;
mod routing;
mod rules;
mod state;
mod usage;
mod watcher;
mod websocket;

#[global_allocator]
static GLOBAL_ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

use axum::http::{header, Extensions, HeaderMap, Method, StatusCode, Version};
use axum::middleware;
use axum::routing::{get, post};
use axum::serve::ListenerExt;
use axum::Router;
use config::load_or_create;
use memory_log::MemoryLogLayer;
use state::{build_provider_clients, AppState, ConfigSnapshot, RuntimeStore};
use std::env;
use std::error::Error;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::Mutex;
use tower_http::compression::predicate::{NotForContentType, Predicate, SizeAbove};
use tower_http::compression::{CompressionLayer, CompressionLevel};
use tower_http::cors::{Any, CorsLayer};
use tower_http::decompression::RequestDecompressionLayer;
use tower_http::services::ServeDir;
use tracing_subscriber::prelude::*;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    #[allow(deprecated)]
    rustls::crypto::ring::default_provider()
        .install_default()
        .map_err(|_| std::io::Error::other("无法安装 rustls ring crypto provider"))?;
    let config_path = config_path();
    let config = load_or_create(&config_path)?;
    let listen = config.server.listen.clone();
    let web_dir = env::var("MYPROXY_WEB_DIR").unwrap_or_else(|_| config.server.web_dir.clone());
    let management_enabled = !config.management.key.is_empty();

    let runtime = Arc::new(RuntimeStore::new(
        config.history_limit,
        config.log_limit,
        config.debug.capture_messages,
        config.debug.message_limit,
    ));
    tracing_subscriber::registry()
        .with(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("myproxyapi=info")),
        )
        .with(tracing_subscriber::fmt::layer())
        .with(MemoryLogLayer::new(runtime.clone()))
        .init();
    runtime
        .reconcile(
            config
                .providers
                .iter()
                .map(|provider| (provider.id.as_str(), f64::from(provider.priority))),
        )
        .await;
    let clients = build_provider_clients(&config)
        .map_err(|message| std::io::Error::new(std::io::ErrorKind::InvalidInput, message))?;
    let state = AppState {
        config_path: Arc::new(config_path.clone()),
        snapshot: Arc::new(arc_swap::ArcSwap::from_pointee(ConfigSnapshot::new(
            config, clients,
        ))),
        model_catalog: Arc::new(model_catalog::ModelCatalogStore::default()),
        model_refresh_queue: Arc::new(state::RefreshQueue::default()),
        extractor_refresh_queue: Arc::new(state::RefreshQueue::default()),
        config_update_lock: Arc::new(Mutex::new(())),
        management_auth: Arc::new(management_auth::ManagementAuthLimiter::new()),
        runtime,
    };

    watcher::spawn(state.clone())?;
    priority::recompute_all(&state).await;
    model_catalog::spawn_scheduler(state.clone());
    extractor::spawn_scheduler(state.clone());
    model_catalog::spawn_full_refresh(state.clone());
    extractor::spawn_full_refresh(state.clone());

    let mut api = Router::new().route("/health", get(admin::health));

    if management_enabled {
        if !PathBuf::from(&web_dir).exists() {
            tracing::warn!(
                web_dir,
                "web directory does not exist; build the Svelte app first"
            );
        }
        let management = Router::new()
            .route("/admin/login", post(admin::login))
            .route("/config", get(admin::get_config).put(admin::put_config))
            .route(
                "/settings",
                get(admin::get_settings).put(admin::put_settings),
            )
            .route(
                "/config-file",
                get(admin::get_raw_config).put(admin::put_raw_config),
            )
            .route("/stats", get(admin::get_stats))
            .route("/history", get(admin::get_history))
            .route("/history/incremental", get(admin::get_history_incremental))
            .route("/in-flight", get(admin::get_in_flight))
            .route("/in-flight/{id}/cancel", post(admin::cancel_in_flight))
            .route("/debug/messages/{id}", get(admin::get_debug_messages))
            .route(
                "/providers/{id}/extractor-debug",
                get(admin::get_extractor_debug),
            )
            .route("/logs", get(admin::get_logs))
            .route("/logs/incremental", get(admin::get_logs_incremental))
            .route("/provider-models", post(admin::fetch_models_from_input))
            .route("/provider-test", post(admin::test_provider))
            .route("/provider-extractor-test", post(admin::test_extractor))
            .route("/models/refresh", post(admin::refresh_model_catalog))
            .route("/providers/refresh", post(admin::refresh_providers))
            .route("/providers/{id}/recover", post(admin::recover_provider))
            .route("/providers/{id}/refresh", post(admin::refresh_provider))
            .route("/providers/{id}/models", post(admin::fetch_models))
            .route("/providers/{id}/copy", post(admin::copy_provider))
            .route("/providers/{id}/export", get(admin::export_provider))
            .route_layer(middleware::from_fn_with_state(
                state.clone(),
                admin::management_auth_guard,
            ));
        api = api.merge(management);
    }

    let public_api = Router::new()
        .route("/v1/models", get(model_catalog::list_models))
        .route(
            "/v1/responses",
            get(websocket::responses).post(proxy::responses),
        )
        .route("/v1/alpha/search", post(proxy::alpha_search))
        .route("/backend-api/codex/alpha/search", post(proxy::alpha_search))
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods([Method::GET, Method::POST])
                .allow_headers([header::AUTHORIZATION, header::CONTENT_TYPE]),
        );
    let mut app = Router::new().merge(public_api).nest("/api", api);
    if management_enabled {
        app = app.fallback_service(ServeDir::new(&web_dir).append_index_html_on_directories(true));
    }

    let compression_predicate = response_compression_predicate();
    let app = app
        .layer(
            CompressionLayer::new()
                .quality(CompressionLevel::Fastest)
                .compress_when(compression_predicate),
        )
        .layer(RequestDecompressionLayer::new())
        .with_state(state);
    tracing::info!(
        %listen,
        config = %config_path.display(),
        management_enabled,
        http2 = true,
        "myproxyapi started"
    );
    let listener = tokio::net::TcpListener::bind(&listen)
        .await?
        .tap_io(|stream| {
            if let Err(error) = stream.set_nodelay(true) {
                tracing::debug!(%error, "failed to enable TCP_NODELAY on incoming socket");
            }
        });
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal())
    .await?;
    tracing::info!("myproxyapi stopped");
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            tracing::warn!(%error, "failed to listen for Ctrl+C shutdown signal");
            std::future::pending::<()>().await;
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(error) => {
                tracing::warn!(%error, "failed to listen for SIGTERM shutdown signal");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => tracing::info!("received SIGINT; starting graceful shutdown"),
        _ = terminate => tracing::info!("received SIGTERM; starting graceful shutdown"),
    }
}

fn response_compression_predicate() -> impl Predicate {
    SizeAbove::new(256)
        .and(NotForContentType::GRPC)
        .and(NotForContentType::IMAGES)
        .and(NotForContentType::SSE)
        .and(compressible_status as fn(StatusCode, Version, &HeaderMap, &Extensions) -> bool)
}

fn compressible_status(
    status: StatusCode,
    _version: Version,
    _headers: &HeaderMap,
    _extensions: &Extensions,
) -> bool {
    status != StatusCode::SWITCHING_PROTOCOLS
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

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Response;

    #[test]
    fn compression_predicate_skips_sse_and_upgrade_but_compresses_json() {
        let predicate = response_compression_predicate();

        let sse = Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/event-stream; charset=utf-8")
            .body(Body::empty())
            .unwrap();
        assert!(!predicate.should_compress(&sse));

        let switching = Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(vec![b'a'; 512]))
            .unwrap();
        assert!(!predicate.should_compress(&switching));

        let large_json = Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(vec![b'a'; 512]))
            .unwrap();
        assert!(predicate.should_compress(&large_json));

        let tiny_json = Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{\"ok\":true}"))
            .unwrap();
        assert!(!predicate.should_compress(&tiny_json));
    }
}
