mod balance;
mod config;
mod context;
mod dav;
mod logger;
mod scan;
mod stats;
mod upstream;
mod upstream_id;
mod xml;

use std::sync::{Arc, Mutex};

use axum::Router;
use axum::http::{HeaderValue, Method, StatusCode, header};
use tokio::signal;
use tokio::sync::Semaphore;

use crate::balance::Balancer;
use crate::context::AppContext;
use crate::logger::Level;
use crate::stats::Stats;
use crate::upstream::UpstreamClient;

#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        logger::log(Level::Error, "Main", &format!("fatal: {e:#}"));
        std::process::exit(1);
    }
}

async fn run() -> anyhow::Result<()> {
    logger::init(Level::Info);

    let config_path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "config.yml".to_string());
    let cfg = config::load(&config_path)?;
    let data_file = config::data_file_path(&config_path);
    let spool_dir = std::path::Path::new(&data_file)
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."))
        .join("spool");
    // 目录按需创建；这里只清扫上次异常退出遗留的 spool 文件。
    if let Ok(entries) = std::fs::read_dir(&spool_dir) {
        for entry in entries.flatten() {
            if entry.path().extension().is_some_and(|ext| ext == "part") {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
    let stats = Arc::new(Stats::load(&data_file)?);
    stats.spawn_saver();

    let mut clients = Vec::with_capacity(cfg.upstream.len());
    let mut balance_stats = Vec::with_capacity(cfg.upstream.len());
    for u in &cfg.upstream {
        let client = Arc::new(UpstreamClient::new(u, cfg.proxy.as_deref())?);
        let s = stats.get(&u.id).await.unwrap_or_default();
        balance_stats.push((u.id.clone(), s.used_bytes, u.capacity));
        clients.push(client);
    }
    let balancer = Arc::new(Balancer::new(&balance_stats));

    let scanner = Arc::new(scan::Scanner::new(
        clients.clone(),
        stats.clone(),
        cfg.scan_interval,
        balancer.clone(),
    ));
    // 启动扫描在后台执行：已有 data.yml 的统计立即可用；首次运行时统计从 0
    // 开始，扫描完成后再覆盖（扫描期间的写入由 Stats 的 delta 槽合并）。
    {
        let scanner = scanner.clone();
        tokio::spawn(async move {
            if let Err(e) = scanner.run_startup().await {
                logger::log(
                    Level::Error,
                    "Cluster",
                    &format!("startup scan failed: {e}"),
                );
            }
        });
    }

    for client in &clients {
        let used = stats.get(client.id()).await.map_or(0, |s| s.used_bytes);
        balancer.refresh(client.id(), used);
    }

    // max_requests=0 表示不限；否则创建对应容量的信号量。
    let request_limit = (cfg.max_requests > 0).then(|| Arc::new(Semaphore::new(cfg.max_requests)));
    let ctx = Arc::new(AppContext {
        config: Arc::new(cfg.clone()),
        clients,
        stats: stats.clone(),
        balancer,
        locks: Arc::new(Mutex::new(Default::default())),
        request_limit,
        write_locks: Arc::new(tokio::sync::Mutex::new(Default::default())),
        spool_dir,
    });

    let app = Router::new()
        .route("/dav", axum::routing::any(dav::handler))
        .route("/dav/", axum::routing::any(dav::handler))
        .route("/dav/{*path}", axum::routing::any(dav::handler))
        .fallback(fallback_handler)
        .with_state(ctx);

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let periodic = {
        let scanner = Arc::clone(&scanner);
        let rx = shutdown_rx.clone();
        tokio::spawn(async move { scanner.run_periodic(rx).await })
    };

    let listener = tokio::net::TcpListener::bind(&cfg.listen).await?;
    logger::log(
        Level::Info,
        "Main",
        &format!("WebDAV aggregation listening on {}", cfg.listen),
    );

    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal(shutdown_tx))
    .await?;

    periodic.abort();
    stats.shutdown().await;
    Ok(())
}

/// 等待 Ctrl-C 或 SIGTERM（Unix）后通知优雅关闭。
async fn shutdown_signal(tx: tokio::sync::watch::Sender<bool>) {
    let ctrl_c = async {
        let _ = signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match signal::unix::signal(signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
    let _ = tx.send(true);
}

/// 非 /dav 路径的兜底处理：OPTIONS * 与 OPTIONS / 返回 WebDAV 能力头，
/// 其它请求记录 HTTP 访问日志后返回 404。
async fn fallback_handler(
    axum::extract::State(ctx): axum::extract::State<Arc<AppContext>>,
    request: axum::extract::Request<axum::body::Body>,
) -> axum::response::Response {
    use axum::response::IntoResponse;

    if let Some(auth) = &ctx.config.auth
        && !crate::dav::check_basic_auth(request.headers(), auth)
    {
        let mut resp = (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
        resp.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            HeaderValue::from_static("Basic realm=\"WebDavAggregation\""),
        );
        return resp;
    }

    let method = request.method().clone();
    let path = request.uri().path().to_string();
    let is_options_star =
        method == Method::OPTIONS && (request.uri() == "*" || path == "/" || path.is_empty());

    if is_options_star {
        let mut resp = StatusCode::OK.into_response();
        resp.headers_mut()
            .insert("DAV", HeaderValue::from_static("1, 2"));
        resp.headers_mut().insert(
            header::ALLOW,
            HeaderValue::from_static(
                "OPTIONS, GET, HEAD, PUT, DELETE, MKCOL, MOVE, COPY, PROPFIND, PROPPATCH, LOCK, UNLOCK",
            ),
        );
        resp.headers_mut()
            .insert("MS-Author-Via", HeaderValue::from_static("DAV"));
        return resp;
    }

    let resp = (StatusCode::NOT_FOUND, "Not Found").into_response();
    // 兜底路由没有 ConnectInfo，客户端 IP 未知，用空串占位。
    logger::http_log(
        method.as_str(),
        resp.status().as_u16(),
        &path,
        std::time::Duration::ZERO,
        0,
        "",
    );
    resp
}
