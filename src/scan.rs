use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use axum::body::to_bytes;

use crate::balance::Balancer;
use crate::stats::Stats;
use crate::upstream::UpstreamClient;
use crate::upstream_id::UpstreamId;

/// 单个 PROPFIND 响应体的上限，防止异常上游拖垮内存。
const MAX_PROPFIND_BYTES: usize = 16 * 1024 * 1024;

/// 单次扫描访问目录数的上限，防止恶意/异常上游用无限新目录拖住扫描。
const MAX_SCAN_DIRS: usize = 200_000;

/// 串行全量扫描一个存储：递归 PROPFIND Depth:1，统计文件数与字节数。
/// 扫描期间的写入由 Stats 的扫描 delta 记账，扫描结束后合并。
async fn scan_storage(client: &UpstreamClient, stats: &Stats) -> Result<()> {
    let id = client.id();
    stats.begin_scan(id).await;
    let result = scan_storage_inner(client, stats, id).await;
    if result.is_err() {
        stats.cancel_scan(id).await;
    }
    result
}

async fn scan_storage_inner(client: &UpstreamClient, stats: &Stats, id: &UpstreamId) -> Result<()> {
    scan_storage_inner_with_limit(client, stats, id, MAX_SCAN_DIRS).await
}

/// 可配置目录上限的扫描实现，便于测试超限分支。
async fn scan_storage_inner_with_limit(
    client: &UpstreamClient,
    stats: &Stats,
    id: &UpstreamId,
    max_dirs: usize,
) -> Result<()> {
    // href 相对于主机根，必须用上游 endpoint 前缀剥离；不能用当前目录 `dir`，
    // 否则 `/dav/<mount>/x` 只会被 `/dav` 兼容分支剥成 `/<mount>/x`，请求时再拼一次前缀。
    let base = client.endpoint().path().to_string();
    let mut used: i64 = 0;
    let mut count: i64 = 0;
    // visited 只在弹出时插入，保证每个目录最多扫描一次；
    // 上游若返回父子互指的 href（环），不会无限递归。
    let mut visited: HashSet<String> = HashSet::new();
    let mut stack: Vec<String> = vec!["/".to_string()];
    while let Some(dir) = stack.pop() {
        if visited.len() >= max_dirs {
            // 超出上限时返回错误，让 cancel_scan 保留旧统计，而不是用部分结果覆盖。
            bail!("scan exceeded MAX_SCAN_DIRS");
        }
        if !visited.insert(dir.clone()) {
            continue;
        }
        let resp = client.propfind(&dir, "1").await?;
        if !matches!(resp.status.as_u16(), 200 | 207) {
            bail!("PROPFIND {dir} returned {}", resp.status);
        }
        let body = to_bytes(resp.body, MAX_PROPFIND_BYTES)
            .await
            .map_err(|e| anyhow::anyhow!("read PROPFIND {dir}: {e}"))?;
        let entries = crate::xml::parse_multistatus(&body, &base)
            .map_err(|e| anyhow::anyhow!("parse PROPFIND {dir}: {e}"))?;
        for e in entries {
            if e.path == dir {
                continue;
            }
            if e.is_dir {
                // 入栈时不去重，避免弹出时被误判为已访问而跳过。
                stack.push(e.path);
            } else {
                used = used.saturating_add(e.size.max(0));
                count += 1;
            }
        }
    }
    stats.finish_scan(id, used, count).await;
    Ok(())
}

/// 判断一个存储是否需要全量扫描：
/// - 首次出现（无统计记录）必扫；
/// - 配置了 scan_interval 且 last_scan 超过该间隔则重扫。
fn needs_scan(stats: &crate::stats::StorageStats, interval: Option<Duration>) -> bool {
    let Some(interval) = interval else {
        return false;
    };
    if interval.is_zero() {
        return false;
    }
    match stats.last_scan {
        None => true,
        Some(last) => {
            let last = last.timestamp();
            let now = chrono::Utc::now().timestamp();
            now.saturating_sub(last) as u64 >= interval.as_secs()
        }
    }
}

pub struct Scanner {
    clients: Vec<Arc<UpstreamClient>>,
    stats: Arc<Stats>,
    interval: Option<Duration>,
    balancer: Arc<Balancer>,
    serial: tokio::sync::Mutex<()>,
}

impl Scanner {
    pub fn new(
        clients: Vec<Arc<UpstreamClient>>,
        stats: Arc<Stats>,
        interval: Option<Duration>,
        balancer: Arc<Balancer>,
    ) -> Self {
        Self {
            clients,
            stats,
            interval,
            balancer,
            serial: tokio::sync::Mutex::new(()),
        }
    }

    /// 串行扫描所有需要扫描的存储。单个存储失败只记日志：启动扫描在后台运行，
    /// 不能让一个暂时不可达的上游阻止整个聚合器开始服务。
    pub async fn run_startup(&self) -> Result<()> {
        let _guard = self.serial.lock().await;
        for client in &self.clients {
            let id = client.id();
            let need = match self.stats.get(id).await {
                None => true,
                Some(s) => needs_scan(&s, self.interval),
            };
            if !need {
                continue;
            }
            crate::logger::log(
                crate::logger::Level::Info,
                "Cluster",
                &format!("scanning storage {} ({})", id, client.endpoint()),
            );
            match scan_storage(client, &self.stats).await {
                Ok(()) => {
                    let used = self.stats.get(id).await.map_or(0, |s| s.used_bytes);
                    self.balancer.refresh(id, used);
                }
                Err(e) => crate::logger::log(
                    crate::logger::Level::Error,
                    "Cluster",
                    &format!("startup scan of storage {id} failed: {e}"),
                ),
            }
        }
        Ok(())
    }

    /// 周期检查：每小时判断一次是否有存储超过 scan_interval 未扫描，串行执行。
    pub async fn run_periodic(self: Arc<Self>, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        let mut ticker = tokio::time::interval(Duration::from_secs(3600));
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = ticker.tick() => {}
                changed = shutdown.changed() => {
                    // 通道关闭（发送端被丢弃）时 `changed()` 立即返回 Err，必须退出，
                    // 否则会在 select 中空转。
                    if changed.is_err() || *shutdown.borrow() {
                        return;
                    }
                    continue;
                }
            }
            let _guard = self.serial.lock().await;
            for client in &self.clients {
                let id = client.id();
                let due = match self.stats.get(id).await {
                    None => true,
                    Some(s) => needs_scan(&s, self.interval),
                };
                if !due || self.stats.is_scanning(id).await {
                    continue;
                }
                crate::logger::log(
                    crate::logger::Level::Info,
                    "Cluster",
                    &format!("periodic scan of storage {} ({})", id, client.endpoint()),
                );
                match scan_storage(client, &self.stats).await {
                    Ok(()) => {
                        // 扫描成功后用最新用量刷新均衡器；refresh 保留 reserved。
                        let used = self.stats.get(id).await.map_or(0, |s| s.used_bytes);
                        self.balancer.refresh(id, used);
                    }
                    Err(e) => {
                        crate::logger::log(
                            crate::logger::Level::Error,
                            "Cluster",
                            &format!("periodic scan of storage {id} failed: {e}"),
                        );
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use axum::routing::any;
    use tokio::net::TcpListener;

    /// 上游对每个 PROPFIND 都返回一个新的子目录 href，使扫描永不自然结束。
    async fn endless_handler(
        axum::extract::State(seq): axum::extract::State<Arc<std::sync::atomic::AtomicUsize>>,
        req: axum::extract::Request,
    ) -> impl IntoResponse {
        let _ = req;
        let n = seq.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let body = format!(
            r#"<?xml version="1.0"?>
<d:multistatus xmlns:d="DAV:">
<d:response><d:href>/dav/dir-{n}</d:href><d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response>
</d:multistatus>"#
        );
        (StatusCode::MULTI_STATUS, body).into_response()
    }

    #[tokio::test]
    async fn scan_exceeding_max_dirs_bails() {
        let seq = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let app = Router::new()
            .route("/{*path}", any(endless_handler))
            .with_state(seq);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let cfg = crate::config::UpstreamConfig {
            id: UpstreamId::new("scan-limit").unwrap(),
            url: format!("http://{addr}/dav/"),
            user: String::new(),
            pass: String::new(),
            capacity: crate::config::Capacity::Ratio { weight: 1.0 },
            concurrency: 0,
        };
        let client = Arc::new(UpstreamClient::new(&cfg, None).unwrap());
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let stats = Arc::new(Stats::load(tmp.path().to_str().unwrap()).unwrap());
        let id = client.id().clone();
        stats.begin_scan(&id).await;
        let err = scan_storage_inner_with_limit(&client, &stats, &id, 3)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("MAX_SCAN_DIRS"));
    }
}
