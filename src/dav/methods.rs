//! WebDAV 方法实现：OPTIONS / PROPFIND / PROPPATCH / GET / HEAD / PUT /
//! DELETE / MKCOL / MOVE / COPY / LOCK / UNLOCK。
//!
//! 错误直接映射为下游 HTTP 响应：不做重试、不换节点、不做容错补偿。

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::{Body, to_bytes};
use axum::http::{HeaderMap, HeaderValue, Method, Request, StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use tokio::io::{AsyncRead, AsyncWriteExt};

use crate::balance::{BalanceError, Balancer};
use crate::context::AppContext;
use crate::dav::conditional;
use crate::dav::discover::{discover, merge_entries, winner_prefers};
use crate::logger;
use crate::upstream::{UpstreamClient, UpstreamError, UpstreamResponse};
use crate::upstream_id::UpstreamId;
use crate::xml::{DavEntry, effective_etag, render_multistatus, render_proppatch_multistatus};

/// 无 Content-Length 上传的落盘块大小与回放块大小。
const SPOOL_CHUNK: usize = 64 * 1024;

/// WebDAV 锁作用域。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LockScope {
    Exclusive,
    Shared,
}

/// WebDAV 内存锁（由 context.rs 持有 `HashMap<String, Vec<Lock>>`）。
#[derive(Clone, Debug)]
pub struct Lock {
    pub token: String,
    pub owner: Option<String>,
    pub expires_at: Option<Instant>,
    /// Depth: 0 为 true；Depth: infinity 为 false。
    pub depth_zero: bool,
    pub scope: LockScope,
}

const DAV_ALL: &str =
    "OPTIONS, GET, HEAD, PUT, DELETE, MKCOL, MOVE, COPY, PROPFIND, PROPPATCH, LOCK, UNLOCK";

/// 写路径互斥句柄。
///
/// 同一聚合路径的并发 PUT/DELETE/MOVE/COPY 必须串行；句柄 Drop 时释放路径锁，
/// 并尽力清理锁表中的空条目（仅剩表中一个弱引用时移除），避免长期运行按写入
/// 路径无界增长。清理用 `try_lock`，拿不到表锁就留给后续请求处理。
struct PathLock {
    table: Arc<tokio::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
    path: String,
    guard: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl PathLock {
    async fn acquire(
        table: Arc<tokio::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
        path: &str,
    ) -> Self {
        let lock = {
            let mut map = table.lock().await;
            map.entry(path.to_string())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
                .clone()
        };
        let guard = lock.lock_owned().await;
        Self {
            table,
            path: path.to_string(),
            guard: Some(guard),
        }
    }
}

impl Drop for PathLock {
    fn drop(&mut self) {
        drop(self.guard.take());
        if let Ok(mut map) = self.table.try_lock()
            && map
                .get(&self.path)
                .is_some_and(|l| Arc::strong_count(l) == 1)
        {
            map.remove(&self.path);
        }
    }
}

/// OPTIONS：返回 DAV 能力。
pub fn options() -> Response {
    let mut resp = StatusCode::OK.into_response();
    resp.headers_mut()
        .insert("DAV", HeaderValue::from_static("1, 2"));
    resp.headers_mut()
        .insert(header::ALLOW, HeaderValue::from_static(DAV_ALL));
    resp.headers_mut()
        .insert("MS-Author-Via", HeaderValue::from_static("DAV"));
    resp
}

// ---------------------------------------------------------------------------
// 路径与头处理辅助
// ---------------------------------------------------------------------------

/// 把 axum 的 URL path 转为规范化的 WebDAV 路径（始终以 `/` 开头）。
///
/// 先规范化完整路径再剥离段边界的 `/dav` 前缀，避免 `/dav/../dav/x`
/// 被先剥前缀再折叠成 `/dav/x` 的路径重组越界。非 `/dav` 命名空间返回 None。
pub fn resolve_dav_path(uri_path: &str) -> Option<String> {
    let p = crate::xml::normalize_href_path(uri_path);
    if p == "/dav" {
        Some("/".to_string())
    } else {
        p.strip_prefix("/dav/").map(|rest| format!("/{rest}"))
    }
}

/// 规范化路径：折叠 `//`、`.`、`..`，始终以 `/` 开头，根为 `/`。
///
/// 用于**已解码**的内部路径的折叠与比较，不再承担百分号解码。
pub fn normalize_path(p: &str) -> String {
    let mut parts: Vec<&str> = Vec::new();
    for seg in p.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            s => parts.push(s),
        }
    }
    if parts.is_empty() {
        "/".to_string()
    } else {
        format!("/{}", parts.join("/"))
    }
}

/// 解析 Destination 头：接受绝对路径或绝对 URI，返回规范化后的 WebDAV 路径。
///
/// 相对形式（既不以 `/` 开头也不含 scheme）直接拒绝；其余与 `resolve_dav_path`
/// 一样先规范化再剥 `/dav` 前缀，避免 `/dav/../dav/y` 的路径重组越界。
pub fn destination_path(header_value: &str) -> Option<String> {
    let raw = header_value.trim();
    if raw.is_empty() || (!raw.starts_with('/') && !raw.contains("://")) {
        return None;
    }
    let p = crate::xml::normalize_href_path(raw);
    if p == "/dav" {
        Some("/".to_string())
    } else {
        p.strip_prefix("/dav/").map(|rest| format!("/{rest}"))
    }
}

/// 解析 Destination，并拒绝指向其它主机的绝对 URI（防止聚合器把请求改写到
/// 攻击者指定的主机；跨主机 Destination 无法用上游端点表示）。
fn destination_path_for(header_value: &str, headers: &HeaderMap) -> Result<String, StatusCode> {
    let raw = header_value.trim();
    if raw.contains("://") {
        let url = url::Url::parse(raw).map_err(|_| StatusCode::BAD_REQUEST)?;
        let target_host = url.host_str().ok_or(StatusCode::BAD_REQUEST)?;
        let target_port = url.port_or_known_default().unwrap_or(0);
        let host_header = headers
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .ok_or(StatusCode::BAD_GATEWAY)?;
        let host_url = url::Url::parse(&format!("http://{host_header}"))
            .map_err(|_| StatusCode::BAD_REQUEST)?;
        let own_host = host_url.host_str().unwrap_or("");
        let own_port = host_url.port_or_known_default().unwrap_or(0);
        if !target_host.eq_ignore_ascii_case(own_host) || target_port != own_port {
            return Err(StatusCode::BAD_GATEWAY);
        }
        return destination_path(url.path()).ok_or(StatusCode::BAD_REQUEST);
    }
    destination_path(raw).ok_or(StatusCode::BAD_REQUEST)
}

/// 把请求中的条件/范围头转发给上游 GET/HEAD。
fn conditional_headers(headers: &HeaderMap, include_if_match: bool) -> HeaderMap {
    let mut out = HeaderMap::new();
    let names: &[&str] = if include_if_match {
        &[
            "range",
            "if-match",
            "if-none-match",
            "if-modified-since",
            "if-unmodified-since",
            "if-range",
        ]
    } else {
        &[
            "range",
            "if-none-match",
            "if-modified-since",
            "if-unmodified-since",
            "if-range",
        ]
    };
    for name in names {
        if let Some(v) = headers.get(*name) {
            // 直接复用小写头名插入；http 的 HeaderName 不区分大小写，上游 reqwest 会规范化。
            if let Ok(hname) = http::header::HeaderName::from_bytes(name.as_bytes()) {
                out.insert(hname, v.clone());
            }
        }
    }
    out
}

/// 构造 WebDAV 扩展方法（http crate 仅为标准方法提供常量）。
pub(crate) fn dav_method(name: &str) -> Method {
    Method::from_bytes(name.as_bytes()).unwrap_or(Method::GET)
}

/// 透传上游响应头到下游，过滤 hop-by-hop 与 Content-Length 之外自行设置者。
fn passthrough_response_headers(upstream: &UpstreamResponse, resp: &mut Response) {
    for (name, value) in upstream.headers.iter() {
        let n = name.as_str();
        if matches!(
            n,
            "connection"
                | "keep-alive"
                | "proxy-authenticate"
                | "proxy-authorization"
                | "te"
                | "trailer"
                | "transfer-encoding"
                | "upgrade"
                | "host"
        ) {
            continue;
        }
        resp.headers_mut().insert(name.clone(), value.clone());
    }
}

/// 上游错误 -> HTTP 响应。网络错误 502；上游状态码原样返回。
fn error_response(err: UpstreamError) -> Response {
    match err {
        UpstreamError::Network(e) => {
            logger::log(
                logger::Level::Warn,
                "DAV",
                &format!("upstream network error: {e}"),
            );
            (StatusCode::BAD_GATEWAY, "Bad Gateway").into_response()
        }
        UpstreamError::Status(s) => status_response(s),
    }
}

/// 状态码响应：204/304 不携带 body，也不设置 Content-Type（RFC 7230 §3.3）。
fn status_response(status: StatusCode) -> Response {
    let mut resp = status.into_response();
    if status == StatusCode::NO_CONTENT || status == StatusCode::NOT_MODIFIED {
        return resp;
    }
    let text = status.canonical_reason().unwrap_or("Error");
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    *resp.body_mut() = Body::from(text.to_string());
    resp
}

fn lock_check(ctx: &AppContext, path: &str, headers: &HeaderMap) -> bool {
    is_locked(&ctx.locks, path, headers)
}

/// DELETE/MOVE 目录时，路径下方的锁同样阻止操作。
fn lock_check_deep(ctx: &AppContext, path: &str, headers: &HeaderMap) -> bool {
    is_locked_deep(&ctx.locks, path, headers)
}

fn lock_expired(lock: &Lock, now: Instant) -> bool {
    lock.expires_at.is_some_and(|e| e <= now)
}

/// 锁是否覆盖 `path`：根路径相同，或根是祖先且 Depth:infinity。
fn lock_covers(root: &str, lock: &Lock, path: &str) -> bool {
    if root == path {
        return true;
    }
    if lock.depth_zero {
        return false;
    }
    if root == "/" {
        return path != "/";
    }
    path.starts_with(&format!("{}/", root.trim_end_matches('/')))
}

/// 检查路径是否被他人锁定（精确路径 + 带 Depth:infinity 的祖先锁）。
pub fn is_locked(
    locks: &Mutex<HashMap<String, Vec<Lock>>>,
    path: &str,
    headers: &HeaderMap,
) -> bool {
    is_locked_deep(locks, path, headers)
}

/// 同时检查路径下方子资源的锁，用于 DELETE/MOVE 目录。
pub fn is_locked_deep(
    locks: &Mutex<HashMap<String, Vec<Lock>>>,
    path: &str,
    headers: &HeaderMap,
) -> bool {
    let p = normalize_path(path);
    let tokens = extract_tokens(headers);
    let now = Instant::now();
    let guard = match locks.lock() {
        Ok(g) => g,
        Err(_) => return false,
    };
    let mut has_shared = false;
    let mut shared_submitted = false;
    for (root, held) in guard.iter() {
        let root = normalize_path(root);
        let is_descendant = root == p || root.starts_with(&format!("{}/", p.trim_end_matches('/')));
        for lock in held {
            if lock_expired(lock, now) {
                continue;
            }
            if !is_descendant && !lock_covers(&root, lock, &p) {
                continue;
            }
            let submitted = tokens.iter().any(|t| t == &lock.token);
            match lock.scope {
                LockScope::Exclusive => {
                    if !submitted {
                        return true;
                    }
                }
                LockScope::Shared => {
                    has_shared = true;
                    shared_submitted |= submitted;
                }
            }
        }
    }
    has_shared && !shared_submitted
}

/// 从 If / Lock-Token 头提取 token（去掉尖括号）。
pub fn extract_tokens(headers: &HeaderMap) -> Vec<String> {
    let mut tokens = Vec::new();
    for header in ["if", "lock-token"] {
        if let Some(val) = headers.get(header).and_then(|v| v.to_str().ok()) {
            for part in val.split(['<', '>']) {
                let t = part.trim();
                if !t.is_empty() && (t.starts_with("urn:") || t.len() >= 16) {
                    tokens.push(t.to_string());
                }
            }
        }
    }
    tokens
}

/// 对 `path` 生效（含祖先 infinity 锁与子锁）的 token 列表，用于求值 If 头。
fn lock_tokens_for(ctx: &AppContext, path: &str) -> Vec<String> {
    let p = normalize_path(path);
    let prefix = format!("{}/", p.trim_end_matches('/'));
    let now = Instant::now();
    let guard = match ctx.locks.lock() {
        Ok(g) => g,
        Err(_) => return Vec::new(),
    };
    let mut out = Vec::new();
    for (root, entries) in guard.iter() {
        let root = normalize_path(root);
        for lock in entries {
            if lock_expired(lock, now) {
                continue;
            }
            if root == p || root.starts_with(&prefix) || lock_covers(&root, lock, &p) {
                out.push(lock.token.clone());
            }
        }
    }
    out
}

/// 求值 If 头；无 If 头时返回 None。
fn if_precondition(
    ctx: &AppContext,
    path: &str,
    headers: &HeaderMap,
    entry: Option<&DavEntry>,
) -> Option<StatusCode> {
    let submitted = extract_tokens(headers);
    conditional::check_if_header(headers, entry, &lock_tokens_for(ctx, path), &submitted)
}

/// 把内存锁投影成 PROPFIND 的 lockdiscovery 视图。
fn build_lock_view(ctx: &AppContext, entries: &[DavEntry]) -> crate::xml::LockView {
    let now = Instant::now();
    let mut view = crate::xml::LockView::default();
    for entry in entries {
        let props = ctx.stats.properties_for(&normalize_path(&entry.path));
        if !props.is_empty() {
            view.dead
                .insert(normalize_path(&entry.path), props.into_iter().collect());
        }
    }
    let guard = match ctx.locks.lock() {
        Ok(g) => g,
        Err(_) => return view,
    };
    for (root, held) in guard.iter() {
        let root = normalize_path(root);
        for lock in held {
            if lock_expired(lock, now) {
                continue;
            }
            let info = crate::xml::LockInfo {
                token: lock.token.clone(),
                exclusive: lock.scope == LockScope::Exclusive,
                depth_zero: lock.depth_zero,
                owner: lock.owner.clone(),
                timeout_secs: lock
                    .expires_at
                    .map_or(300, |e| e.duration_since(now).as_secs().max(1)),
            };
            for entry in entries {
                let p = normalize_path(&entry.path);
                if lock_covers(&root, lock, &p) {
                    view.by_path.entry(p).or_default().push(info.clone());
                }
            }
        }
    }
    view
}

// ---------------------------------------------------------------------------
// PROPFIND
// ---------------------------------------------------------------------------

/// 从请求读取 Depth 头：默认 1；只接受 0/1/infinity。
fn parse_depth(headers: &HeaderMap) -> Result<String, StatusCode> {
    match headers
        .get("depth")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
    {
        None => Ok("infinity".to_string()),
        Some("1") => Ok("1".to_string()),
        Some("0") => Ok("0".to_string()),
        Some(v) if v.eq_ignore_ascii_case("infinity") => Ok("infinity".to_string()),
        Some(_) => Err(StatusCode::BAD_REQUEST),
    }
}

/// PROPFIND：并发向所有上游 discover，按 winner 合并后渲染 207。
pub async fn propfind(ctx: &Arc<AppContext>, request: Request<Body>) -> Response {
    let Some(path) = resolve_dav_path(request.uri().path()) else {
        return status_response(StatusCode::NOT_FOUND);
    };
    let depth = match parse_depth(request.headers()) {
        Ok(depth) => depth,
        Err(status) => return status_response(status),
    };
    if depth == "infinity" {
        // RFC 4918 §9.1 允许服务器以 403 + propfind-finite-depth 拒绝无限深度。
        let mut resp = StatusCode::FORBIDDEN.into_response();
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/xml; charset=utf-8"),
        );
        *resp.body_mut() = Body::from(
            "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<D:error xmlns:D=\"DAV:\"><D:propfind-finite-depth/></D:error>",
        );
        return resp;
    }
    let body = match to_bytes(request.into_body(), 1024 * 1024).await {
        Ok(b) => b,
        Err(_) => return (StatusCode::BAD_REQUEST, "Bad Request").into_response(),
    };
    let req = match crate::xml::parse_propfind(&body) {
        Ok(r) => r,
        Err(e) => {
            logger::log(
                logger::Level::Warn,
                "DAV",
                &format!("invalid PROPFIND body: {e}"),
            );
            return (StatusCode::BAD_REQUEST, "Invalid PROPFIND body").into_response();
        }
    };

    let mut entries = match discover_all(ctx, &path, &depth).await {
        Ok(entries) => entries,
        Err(status) => return status_response(status),
    };

    // 合并：同路径按 winner 规则取一个（目录优先 / mtime 新 / id 小）。
    entries = merge_entries(entries);
    entries.sort_by(|a, b| a.path.cmp(&b.path).then(a.storage_id.cmp(&b.storage_id)));

    // 仅根节点合成虚拟条目；其它路径若所有上游都无条目则返回 404，避免伪造 207。
    if !entries.iter().any(|e| normalize_path(&e.path) == path) {
        if path != "/" {
            return status_response(StatusCode::NOT_FOUND);
        }
        entries.insert(
            0,
            DavEntry {
                storage_id: None,
                path: path.clone(),
                href: "/dav/".to_string(),
                is_dir: true,
                size: 0,
                mtime: None,
                etag: None,
                content_type: None,
            },
        );
    }

    let nodes = ctx.balancer.snapshot();
    let used: i64 = nodes.iter().fold(0i64, |acc, n| acc.saturating_add(n.used));
    // 比例权重模式没有物理容量上限：公布已用量，但不伪造 available。
    let quota: Option<(i64, Option<i64>)> = if nodes.is_empty() {
        None
    } else {
        let available = nodes
            .iter()
            .filter_map(|n| {
                n.cap
                    .available_bytes()
                    .map(|cap| (cap.saturating_sub(n.used).saturating_sub(n.reserved)).max(0))
            })
            .fold(0i64, i64::saturating_add);
        let available = nodes
            .iter()
            .any(|n| n.cap.available_bytes().is_some())
            .then_some(available);
        Some((used, available))
    };
    let lock_view = build_lock_view(ctx, &entries);
    let xml = render_multistatus(&path, &entries, &req, quota, Some(&lock_view));

    let mut resp = StatusCode::MULTI_STATUS.into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/xml; charset=utf-8"),
    );
    *resp.body_mut() = Body::from(xml);
    resp
}

fn upstream_error_status(err: &UpstreamError) -> StatusCode {
    match err {
        UpstreamError::Status(s) => *s,
        UpstreamError::Network(_) => StatusCode::BAD_GATEWAY,
    }
}

/// 记录上游失败状态：优先保留服务端错误，便于下游区分故障类型。
fn note_failure(slot: &mut Option<StatusCode>, status: StatusCode) {
    if slot.is_none() || status.is_server_error() {
        *slot = Some(status);
    }
}

/// 并发对全部上游 PROPFIND，收集 DavEntry。
/// `fail_on_upstream_error` 为 true 时任一上游失败即返回对应状态；
/// 为 false 时跳过失败上游，全部上游均失败仍返回错误。
async fn discover_all(
    ctx: &Arc<AppContext>,
    path: &str,
    depth: &str,
) -> Result<Vec<DavEntry>, axum::http::StatusCode> {
    let fail_fast = ctx.config.fail_on_upstream_error;
    let mut handles = Vec::with_capacity(ctx.clients.len());
    for client in &ctx.clients {
        let c = client.clone();
        let p = path.to_string();
        let d = depth.to_string();
        handles.push(tokio::spawn(async move { discover(&c, &p, &d).await }));
    }
    let mut all = Vec::new();
    let mut successes = 0usize;
    let mut failure: Option<StatusCode> = None;
    for h in handles {
        match h.await {
            Ok(Ok(mut entries)) => {
                successes += 1;
                all.append(&mut entries);
            }
            Ok(Err(e)) => {
                logger::log(
                    logger::Level::Warn,
                    "DAV",
                    &format!("discover {path} failed: {e}"),
                );
                let status = upstream_error_status(&e);
                if fail_fast {
                    return Err(status);
                }
                note_failure(&mut failure, status);
            }
            Err(e) => {
                logger::log(
                    logger::Level::Warn,
                    "DAV",
                    &format!("discover task failed: {e}"),
                );
                if fail_fast {
                    return Err(StatusCode::INTERNAL_SERVER_ERROR);
                }
                note_failure(&mut failure, StatusCode::INTERNAL_SERVER_ERROR);
            }
        }
    }
    if successes == 0
        && let Some(status) = failure
    {
        return Err(status);
    }
    Ok(all)
}

/// 把 discover 结果按 storage id 聚合（只保留 `path` 命中的条目；同节点重复时取最后一条）。
fn index_entries(entries: Vec<DavEntry>, path: &str) -> HashMap<UpstreamId, DavEntry> {
    let target = normalize_path(path);
    let mut out = HashMap::new();
    for e in entries {
        if normalize_path(&e.path) != target {
            continue;
        }
        if let Some(id) = e.storage_id.clone() {
            out.insert(id, e);
        }
    }
    out
}

// ---------------------------------------------------------------------------
// GET / HEAD
// ---------------------------------------------------------------------------

/// GET/HEAD：并发 PROPFIND Depth:0 找到 winner，再单路流式 GET。
pub async fn get_head(ctx: &Arc<AppContext>, request: Request<Body>, is_head: bool) -> Response {
    let Some(path) = resolve_dav_path(request.uri().path()) else {
        return status_response(StatusCode::NOT_FOUND);
    };
    let headers = request.headers().clone();

    // 发现阶段：并发 PROPFIND Depth:0，取目录优先 / mtime 新 / id 小者。
    let winner = match discover_winner(ctx, &path).await {
        Ok(winner) => winner,
        Err(status) => return status_response(status),
    };
    let Some((client, entry)) = winner else {
        return status_response(StatusCode::NOT_FOUND);
    };
    if let Some(code) = if_precondition(ctx, &path, &headers, Some(&entry)) {
        return status_response(code);
    }

    if entry.is_dir {
        let mut resp = StatusCode::OK.into_response();
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/html; charset=utf-8"),
        );
        if !is_head {
            *resp.body_mut() = Body::from(format!(
                "<html><body><h1>Directory: {}</h1></body></html>",
                html_escape(&path)
            ));
        }
        return resp;
    }

    // 文件路径不得以 `/` 结尾（目录才允许），避免同一对象出现两种 URL。
    if request.uri().path().ends_with('/') {
        return status_response(StatusCode::NOT_FOUND);
    }
    if let Some(code) = conditional::check_read(&headers, &entry) {
        let mut resp = status_response(code);
        if code == StatusCode::NOT_MODIFIED {
            if let Ok(value) = HeaderValue::from_str(&effective_etag(&entry)) {
                resp.headers_mut().insert(header::ETAG, value);
            }
            if let Some(mtime) = entry.mtime
                && let Ok(value) = HeaderValue::from_str(&http_date(mtime))
            {
                resp.headers_mut().insert(header::LAST_MODIFIED, value);
            }
        }
        return resp;
    }

    if is_head {
        let mut resp = StatusCode::OK.into_response();
        resp.headers_mut().insert(
            header::CONTENT_LENGTH,
            HeaderValue::from_str(&entry.size.to_string()).unwrap(),
        );
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_str(
                entry
                    .content_type
                    .as_deref()
                    .unwrap_or("application/octet-stream"),
            )
            .unwrap_or(HeaderValue::from_static("application/octet-stream")),
        );
        // 回退 ETag 与 PROPFIND/GET 完全一致，客户端才能用 HEAD 结果做条件请求。
        resp.headers_mut().insert(
            header::ETAG,
            HeaderValue::from_str(&effective_etag(&entry)).unwrap_or(HeaderValue::from_static("")),
        );
        if let Some(mtime) = entry.mtime {
            resp.headers_mut().insert(
                header::LAST_MODIFIED,
                HeaderValue::from_str(&http_date(mtime)).unwrap_or(HeaderValue::from_static("")),
            );
        }
        resp.headers_mut()
            .insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
        return resp;
    }

    let fwd = conditional_headers(&headers, false);
    match client.get_stream(&path, fwd).await {
        Ok(upstream) => {
            // 上游重定向对客户端没有意义：改写后的 Location 会指向聚合器自己，
            // 因此直接 502 并记录 warn，而不是把 3xx 透传给下游。
            if upstream.status.is_redirection() {
                logger::log(
                    logger::Level::Warn,
                    "DAV",
                    &format!(
                        "upstream GET {path} on storage {} answered {}: not following",
                        client.id(),
                        upstream.status
                    ),
                );
                return (StatusCode::BAD_GATEWAY, "Bad Gateway").into_response();
            }
            // 上游的 416 也能正常返回：补上 Content-Range 告知实际长度。
            if upstream.status == StatusCode::RANGE_NOT_SATISFIABLE {
                let mut resp = status_response(upstream.status);
                if let Ok(value) = HeaderValue::from_str(&format!("bytes */{}", entry.size)) {
                    resp.headers_mut().insert(header::CONTENT_RANGE, value);
                }
                return resp;
            }
            let status = upstream.status;
            let mut resp = status.into_response();
            passthrough_response_headers(&upstream, &mut resp);
            // 上游没有 ETag/Last-Modified 时，用发现阶段的一致值补齐：
            // 否则同一个文件在 PROPFIND 与 GET 下身份不一致，条件请求会反复命中/失效。
            if !resp.headers().contains_key(header::ETAG)
                && let Ok(value) = HeaderValue::from_str(&effective_etag(&entry))
            {
                resp.headers_mut().insert(header::ETAG, value);
            }
            if !resp.headers().contains_key(header::LAST_MODIFIED)
                && let Some(mtime) = entry.mtime
                && let Ok(value) = HeaderValue::from_str(&http_date(mtime))
            {
                resp.headers_mut().insert(header::LAST_MODIFIED, value);
            }
            if !resp.headers().contains_key(header::CONTENT_TYPE)
                && let Some(ct) = &entry.content_type
                && let Ok(value) = HeaderValue::from_str(ct)
            {
                resp.headers_mut().insert(header::CONTENT_TYPE, value);
            }
            *resp.body_mut() = upstream.body;
            resp
        }
        Err(e) => error_response(e),
    }
}

/// 并发 PROPFIND Depth:0 所有上游，选出 winner（目录优先；mtime 新 / id 小）。
///
/// 用 PROPFIND 代替 HEAD：部分上游对文件 HEAD 返回 404，导致 PROPFIND 可见的
/// 文件在 GET 阶段误判不存在；Depth:0 同时能拿到正确的 is_dir/size/mtime/etag。
async fn discover_winner(
    ctx: &Arc<AppContext>,
    path: &str,
) -> Result<Option<(Arc<crate::upstream::UpstreamClient>, DavEntry)>, StatusCode> {
    let fail_fast = ctx.config.fail_on_upstream_error;
    let mut handles = Vec::with_capacity(ctx.clients.len());
    for client in &ctx.clients {
        let c = client.clone();
        let p = path.to_string();
        handles.push(tokio::spawn(async move {
            match discover(&c, &p, "0").await {
                Ok(entries) => Ok(entries
                    .into_iter()
                    .find(|e| normalize_path(&e.path) == normalize_path(&p))),
                Err(e) => {
                    logger::log(
                        logger::Level::Warn,
                        "DAV",
                        &format!("PROPFIND {p} on storage {} failed: {e}", c.id()),
                    );
                    Err(upstream_error_status(&e))
                }
            }
        }));
    }
    let mut best: Option<(Arc<crate::upstream::UpstreamClient>, DavEntry)> = None;
    let mut successes = 0usize;
    let mut failure: Option<StatusCode> = None;
    for h in handles {
        match h.await {
            Ok(Ok(maybe_entry)) => {
                successes += 1;
                if let Some(entry) = maybe_entry {
                    let client = entry
                        .storage_id
                        .as_ref()
                        .and_then(|id| ctx.clients.iter().find(|c| c.id() == id).cloned());
                    if let Some(client) = client {
                        match &best {
                            Some((_, cur)) if !winner_prefers(&entry, cur) => {}
                            _ => best = Some((client, entry)),
                        }
                    }
                }
            }
            Ok(Err(status)) => note_failure(&mut failure, status),
            Err(e) => {
                logger::log(
                    logger::Level::Warn,
                    "DAV",
                    &format!("PROPFIND {path} task failed: {e}"),
                );
                note_failure(&mut failure, StatusCode::INTERNAL_SERVER_ERROR);
            }
        }
    }
    if let Some(status) = failure
        && (fail_fast || successes == 0)
    {
        return Err(status);
    }
    Ok(best)
}

// ---------------------------------------------------------------------------
// PUT
// ---------------------------------------------------------------------------

/// PUT：完整落盘后再上传到同目录临时名，最后以同节点 MOVE 提交。
///
/// 先落盘才能知道真实长度：客户端中途断开时不会在上游留下半个文件；
/// 临时名 + MOVE 让覆盖写在失败时保留旧文件。新文件只在父目录存在的节点
/// 上选择，避免制造无法通过聚合视图发现的孤儿对象。
pub async fn put(ctx: &Arc<AppContext>, request: Request<Body>) -> Response {
    let Some(path) = resolve_dav_path(request.uri().path()) else {
        return status_response(StatusCode::NOT_FOUND);
    };
    if path == "/" || request.uri().path().ends_with('/') {
        return status_response(StatusCode::METHOD_NOT_ALLOWED);
    }
    let headers = request.headers().clone();
    if headers.contains_key("content-range") {
        return (StatusCode::BAD_REQUEST, "Content-Range is not supported").into_response();
    }

    // 写操作互斥：同一 path 的并发 PUT/DELETE/MOVE/COPY 串行执行。
    let _path_lock = PathLock::acquire(ctx.write_locks.clone(), &path).await;
    if lock_check(ctx, &path, &headers) {
        return status_response(StatusCode::LOCKED);
    }

    let existing = match discover_winner(ctx, &path).await {
        Ok(existing) => existing,
        Err(status) => return status_response(status),
    };
    if existing.as_ref().is_some_and(|(_, e)| e.is_dir) {
        return status_response(StatusCode::METHOD_NOT_ALLOWED);
    }
    if let Some(code) = conditional::check_write(&headers, existing.as_ref().map(|(_, e)| e)) {
        return status_response(code);
    }
    if let Some(code) = if_precondition(ctx, &path, &headers, existing.as_ref().map(|(_, e)| e)) {
        return status_response(code);
    }
    let (old_id, old_size) = match &existing {
        Some((_, e)) => (e.storage_id.clone(), e.size.max(0)),
        None => (None, 0),
    };

    // 父目录必须在该上游存在，否则上游会 409；提前筛选可给出明确响应。
    let parent = match parent_path(&path) {
        Some(parent) => parent,
        None => return status_response(StatusCode::CONFLICT),
    };
    let parent_entries = match discover_all(ctx, &parent, "0").await {
        Ok(entries) => index_entries(entries, &parent),
        Err(status) => return status_response(status),
    };
    let mut eligible: HashSet<UpstreamId> = parent_entries
        .iter()
        .filter(|(_, e)| e.is_dir)
        .map(|(id, _)| id.clone())
        .collect();
    if let Some(id) = &old_id {
        // 已存在的文件优先保持在原存储；父目录探测异常不应让覆盖写改道。
        eligible.insert(id.clone());
    }
    if eligible.is_empty() {
        return status_response(StatusCode::CONFLICT);
    }

    // 先落盘：客户端断开时直接结束，不触碰上游；同时得到真实长度。
    let (body, size, spool) = match spool_body(ctx, request.into_body()).await {
        Ok(parts) => parts,
        Err(e) => {
            logger::log(
                logger::Level::Warn,
                "DAV",
                &format!("spool upload body for {path} failed: {e}"),
            );
            return status_response(StatusCode::BAD_REQUEST);
        }
    };

    // 覆盖写先释放旧占用再预留；Drop 负责在未提交时同时回滚预留与旧占用。
    if let Some(id) = &old_id {
        ctx.balancer.release(id, old_size);
    }
    let selected = match ctx
        .balancer
        .pick_from(size, old_id.as_ref(), Some(&eligible))
    {
        Ok(selected) => selected,
        Err(e) => {
            if let Some(id) = &old_id {
                ctx.balancer.add_used(id, old_size);
            }
            drop(spool);
            return balance_error_response(e);
        }
    };
    let mut reservation = ReservationGuard {
        balancer: ctx.balancer.as_ref(),
        id: selected.clone(),
        size,
        old: old_id.clone().map(|id| (id, old_size)),
        committed: false,
    };
    let Some(client) = ctx.clients.iter().find(|c| c.id() == &selected).cloned() else {
        return status_response(StatusCode::BAD_GATEWAY);
    };

    let mut fwd = headers.clone();
    fwd.remove(header::CONTENT_LENGTH);
    fwd.remove(http::header::TRANSFER_ENCODING);
    fwd.remove(http::header::EXPECT);
    fwd.remove("content-range");
    // 条件头已针对最终路径在本地求值；临时路径是新建资源，转发会让上游误判。
    for name in [
        "if-match",
        "if-none-match",
        "if-unmodified-since",
        "if-modified-since",
        "if-range",
        "if",
        "lock-token",
        "destination",
        "overwrite",
        "depth",
    ] {
        fwd.remove(name);
    }
    fwd.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&size.to_string()).unwrap(),
    );

    // 临时名与目标同目录，MOVE 不跨目录，部分上游会拒绝跨目录/跨存储的 MOVE。
    let temp = temp_sibling(&path);
    let mut temp_guard = TempPathGuard {
        client: Some(client.clone()),
        path: temp.clone(),
        armed: true,
    };

    let put_result = client
        .request_stream(dav_method("PUT"), &temp, fwd, body)
        .await;
    drop(spool);

    let put_status = match put_result {
        Ok(up) if up.status.is_success() => up.status,
        Ok(up) => {
            drop(temp_guard);
            return status_response(up.status);
        }
        Err(e) => {
            drop(temp_guard);
            return error_response(e);
        }
    };
    let _ = put_status;

    let mut move_headers = HeaderMap::new();
    if let Ok(value) = HeaderValue::from_str(&upstream_destination_url(client.endpoint(), &path)) {
        move_headers.insert("destination", value);
    }
    move_headers.insert("overwrite", HeaderValue::from_static("T"));
    let moved = client
        .request_stream(dav_method("MOVE"), &temp, move_headers, Body::empty())
        .await;
    match moved {
        Ok(up) if up.status.is_success() => {
            temp_guard.armed = false;
            ctx.stats
                .adjust(
                    &selected,
                    size - old_size,
                    if old_id.is_some() { 0 } else { 1 },
                )
                .await;
            ctx.balancer.commit(&selected, size, 0);
            reservation.committed = true;
            status_response(if old_id.is_some() {
                StatusCode::NO_CONTENT
            } else {
                StatusCode::CREATED
            })
        }
        Ok(up) => {
            delete_upstream(&client, &temp).await;
            status_response(up.status)
        }
        Err(e) => {
            delete_upstream(&client, &temp).await;
            error_response(e)
        }
    }
}

/// IMF-fixdate(HTTP-date),用于 Last-Modified 等响应头。
fn http_date(t: chrono::DateTime<chrono::Utc>) -> String {
    t.format("%a, %d %b %Y %H:%M:%S GMT").to_string()
}

/// 父目录路径；根目录没有父目录。
fn parent_path(path: &str) -> Option<String> {
    path_parent(path)
}

/// 同目录临时路径（保留扩展名，便于上游按扩展名处理 MIME）。
fn temp_sibling(path: &str) -> String {
    let p = normalize_path(path);
    let (parent, name) = match p.rfind('/') {
        Some(0) => ("/", p[1..].to_string()),
        Some(i) => (&p[..i], p[i + 1..].to_string()),
        None => ("/", p.clone()),
    };
    format!("{parent}/.wda-tmp-{}-{name}", uuid_v4())
}

async fn delete_upstream(client: &crate::upstream::UpstreamClient, path: &str) {
    let _ = client
        .request_stream(dav_method("DELETE"), path, HeaderMap::new(), Body::empty())
        .await;
}

/// 未提交的上传在请求被取消时异步删除上游临时文件。
struct TempPathGuard {
    client: Option<Arc<crate::upstream::UpstreamClient>>,
    path: String,
    armed: bool,
}

impl Drop for TempPathGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let Some(client) = self.client.take() else {
            return;
        };
        let path = std::mem::take(&mut self.path);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move { delete_upstream(&client, &path).await });
        }
    }
}

/// 写预留的同步 RAII 守卫：未提交时（包括 future 被取消）自动回滚预留。
struct ReservationGuard<'a> {
    balancer: &'a Balancer,
    id: UpstreamId,
    size: i64,
    /// 覆盖写时调用方已 release 的旧占用，未提交时恢复。
    old: Option<(UpstreamId, i64)>,
    committed: bool,
}

impl Drop for ReservationGuard<'_> {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        self.balancer.rollback(&self.id, self.size);
        if let Some((old_id, old_size)) = &self.old {
            self.balancer.add_used(old_id, *old_size);
        }
    }
}

/// 临时落盘文件的 RAII 守卫：正常完成、错误分支与 handler future 被取消
/// （客户端断开）都会删除文件。启动时还会清扫一次残留（见 main.rs）。
struct SpoolGuard {
    path: PathBuf,
}

impl Drop for SpoolGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// 无 Content-Length 的上传：把 body 流式落盘到 `ctx.spool_dir`，返回可回放的文件流、真实大小与临时文件路径。
///
/// 不整体缓冲的理由：无 Content-Length 的客户端可以推送任意大小的 body，
/// 内存缓冲会直接把进程撑爆；落盘只受磁盘约束，且上传完成即可删除。
async fn spool_body(
    ctx: &AppContext,
    body: Body,
) -> Result<(Body, i64, Option<SpoolGuard>), axum::Error> {
    static SPOOL_SEQ: AtomicU64 = AtomicU64::new(0);

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let seq = SPOOL_SEQ.fetch_add(1, Ordering::Relaxed);

    tokio::fs::create_dir_all(&ctx.spool_dir)
        .await
        .map_err(axum::Error::new)?;
    let path = ctx.spool_dir.join(format!("{nanos:x}-{seq:x}.part"));

    let mut file = tokio::fs::File::create(&path)
        .await
        .map_err(axum::Error::new)?;
    let mut stream = body.into_data_stream();
    let mut scratch: Vec<u8> = Vec::with_capacity(SPOOL_CHUNK);
    let mut total: i64 = 0;

    while let Some(chunk) = stream.next().await {
        let chunk = match chunk {
            Ok(c) => c,
            Err(e) => {
                drop(file);
                let _ = tokio::fs::remove_file(&path).await;
                return Err(e);
            }
        };
        total = total.saturating_add(chunk.len() as i64);
        scratch.extend_from_slice(&chunk);
        // 攒满 64KiB 再落盘，避免每个小帧一次 syscall。
        if scratch.len() >= SPOOL_CHUNK {
            if let Err(e) = file.write_all(&scratch).await {
                drop(file);
                let _ = tokio::fs::remove_file(&path).await;
                return Err(axum::Error::new(e));
            }
            scratch.clear();
        }
    }
    if !scratch.is_empty()
        && let Err(e) = file.write_all(&scratch).await
    {
        drop(file);
        let _ = tokio::fs::remove_file(&path).await;
        return Err(axum::Error::new(e));
    }
    if let Err(e) = file.flush().await {
        drop(file);
        let _ = tokio::fs::remove_file(&path).await;
        return Err(axum::Error::new(e));
    }
    drop(file);

    // 写入用的是 write-only 句柄，回放需要重新以只读打开。
    let replay_file = match tokio::fs::File::open(&path).await {
        Ok(f) => f,
        Err(e) => {
            let _ = tokio::fs::remove_file(&path).await;
            return Err(axum::Error::new(e));
        }
    };
    let replay = FileStream {
        file: replay_file,
        buf: vec![0u8; SPOOL_CHUNK],
        pos: 0,
        len: 0,
        eof: false,
    };
    Ok((Body::from_stream(replay), total, Some(SpoolGuard { path })))
}

/// 回放 spool 文件的最小 `Stream`：按 64KiB 块从 `tokio::fs::File` 读出。
struct FileStream {
    file: tokio::fs::File,
    buf: Vec<u8>,
    pos: usize,
    len: usize,
    eof: bool,
}

impl Stream for FileStream {
    type Item = std::io::Result<Bytes>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if this.pos < this.len {
                let end = (this.pos + SPOOL_CHUNK).min(this.len);
                let out = Bytes::copy_from_slice(&this.buf[this.pos..end]);
                this.pos = end;
                return Poll::Ready(Some(Ok(out)));
            }
            if this.eof {
                return Poll::Ready(None);
            }
            let filled = {
                let mut read_buf = tokio::io::ReadBuf::new(&mut this.buf);
                match Pin::new(&mut this.file).poll_read(cx, &mut read_buf) {
                    Poll::Ready(Ok(())) => read_buf.filled().len(),
                    Poll::Ready(Err(e)) => return Poll::Ready(Some(Err(e))),
                    Poll::Pending => return Poll::Pending,
                }
            };
            this.pos = 0;
            this.len = filled;
            if filled == 0 {
                this.eof = true;
                return Poll::Ready(None);
            }
        }
    }
}

fn balance_error_response(err: BalanceError) -> Response {
    match err {
        BalanceError::InsufficientStorage => {
            (StatusCode::INSUFFICIENT_STORAGE, "Insufficient Storage").into_response()
        }
    }
}

// ---------------------------------------------------------------------------
// DELETE
// ---------------------------------------------------------------------------

/// DELETE：先完整预检每个上游，再删除实际存在的副本。
///
/// 任何上游的发现或目录子树统计失败都会中止操作（502），不会出现“删掉了
/// 一部分、账却算不出来”。删除成功的节点按实际子树大小扣减统计。
pub async fn delete(ctx: &Arc<AppContext>, request: Request<Body>) -> Response {
    let Some(path) = resolve_dav_path(request.uri().path()) else {
        return status_response(StatusCode::NOT_FOUND);
    };
    if path == "/" {
        return status_response(StatusCode::FORBIDDEN);
    }
    let headers = request.headers().clone();
    let _path_lock = PathLock::acquire(ctx.write_locks.clone(), &path).await;
    if lock_check_deep(ctx, &path, &headers) {
        return status_response(StatusCode::LOCKED);
    }

    // 预检：发现失败或目录统计失败时不执行任何删除。
    // fail_on_upstream_error=false 时跳过失败上游，只处理其余正常上游。
    let fail_fast = ctx.config.fail_on_upstream_error;
    let mut present: Vec<(Arc<UpstreamClient>, DavEntry, i64, i64)> = Vec::new();
    let mut successes = 0usize;
    let mut failure: Option<StatusCode> = None;
    for client in &ctx.clients {
        let preflight: Result<Option<(DavEntry, i64, i64)>, UpstreamError> = async {
            let entries = discover(client, &path, "0").await?;
            let Some(entry) = entries
                .into_iter()
                .find(|e| normalize_path(&e.path) == path)
            else {
                return Ok(None);
            };
            let (bytes, files) = if entry.is_dir {
                collect_subtree(client, &path).await?
            } else {
                (entry.size.max(0), 1)
            };
            Ok(Some((entry, bytes, files)))
        }
        .await;
        match preflight {
            Ok(Some((entry, bytes, files))) => {
                successes += 1;
                present.push((client.clone(), entry, bytes, files));
            }
            Ok(None) => successes += 1,
            Err(e) => {
                logger::log(
                    logger::Level::Warn,
                    "DAV",
                    &format!(
                        "DELETE preflight {path} on storage {} failed: {e}",
                        client.id()
                    ),
                );
                if fail_fast {
                    return error_response(e);
                }
                note_failure(&mut failure, upstream_error_status(&e));
            }
        }
    }
    if successes == 0
        && let Some(status) = failure
    {
        return status_response(status);
    }
    if present.is_empty() {
        return status_response(StatusCode::NOT_FOUND);
    }

    // 预条件以 winner 为准；删除操作没有 304 语义。
    let winner = match discover_winner(ctx, &path).await {
        Ok(winner) => winner,
        Err(status) => return status_response(status),
    };
    let winner_entry = winner.as_ref().map(|(_, e)| e);
    if let Some(code) = conditional::check_write(&headers, winner_entry) {
        return status_response(code);
    }
    if let Some(code) = if_precondition(ctx, &path, &headers, winner_entry) {
        return status_response(code);
    }

    let mut handles = Vec::with_capacity(present.len());
    for (client, entry, bytes, files) in present {
        let p = path.clone();
        handles.push(tokio::spawn(async move {
            let result = client
                .request_stream(dav_method("DELETE"), &p, HeaderMap::new(), Body::empty())
                .await;
            (client.id().clone(), entry.is_dir, bytes, files, result)
        }));
    }

    let mut failures: Vec<(Option<UpstreamId>, StatusCode, String)> = Vec::new();
    let mut successes: Vec<(UpstreamId, i64, i64)> = Vec::new();
    for h in handles {
        match h.await {
            Ok((id, _is_dir, bytes, files, Ok(up)))
                if up.status.is_success() || up.status == StatusCode::NOT_FOUND =>
            {
                successes.push((id, bytes, files));
            }
            Ok((id, _, _, _, Ok(up))) => failures.push((
                Some(id),
                up.status,
                up.status.canonical_reason().unwrap_or("Error").to_string(),
            )),
            Ok((id, _, _, _, Err(e))) => {
                logger::log(
                    logger::Level::Warn,
                    "DAV",
                    &format!("DELETE {path} on storage {id} failed: {e}"),
                );
                failures.push((
                    Some(id),
                    StatusCode::BAD_GATEWAY,
                    format!("network error: {e}"),
                ));
            }
            Err(e) => failures.push((None, StatusCode::BAD_GATEWAY, format!("task failed: {e}"))),
        }
    }

    for (id, bytes, files) in &successes {
        if *bytes != 0 || *files != 0 {
            ctx.stats.adjust(id, -*bytes, -*files).await;
        }
        ctx.balancer.release(id, *bytes);
    }
    if let Ok(mut locks) = ctx.locks.lock() {
        locks.retain(|p, _| !(p == &path || p.starts_with(&format!("{path}/"))));
    }
    // 属性随资源一并删除；部分节点失败时资源仍存在，保留属性避免误删。
    if failures.is_empty() {
        ctx.stats.remove_properties(&path).await;
        return status_response(StatusCode::NO_CONTENT);
    }
    let mut resp = StatusCode::MULTI_STATUS.into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/xml; charset=utf-8"),
    );
    *resp.body_mut() = Body::from(render_delete_multistatus(&path, &failures));
    resp
}

/// 递归统计某个节点上一个**目录**子树的总大小与文件数（BFS，`visited` 防环）。
///
/// 只在该节点内部递归：每个子目录一次 Depth:1 PROPFIND，不跨节点扇出。
/// 调用方负责“该路径是文件”的情形（直接用 Depth:0 的 size）。
async fn collect_subtree(
    client: &Arc<UpstreamClient>,
    root: &str,
) -> Result<(i64, i64), UpstreamError> {
    let root = normalize_path(root);
    let mut visited: HashSet<String> = HashSet::new();
    let mut queue: VecDeque<String> = VecDeque::new();
    let mut bytes: i64 = 0;
    let mut files: i64 = 0;

    visited.insert(root.clone());
    queue.push_back(root.clone());
    // 上限防止异常上游用不断出现的“新目录”拖住 DELETE 的统计阶段。
    while let Some(dir) = queue.pop_front() {
        if visited.len() > 200_000 {
            return Err(UpstreamError::Status(StatusCode::BAD_GATEWAY));
        }
        for e in discover(client, &dir, "1").await? {
            let p = normalize_path(&e.path);
            // Depth:1 会把目录自身也返回。
            if p == dir {
                continue;
            }
            if e.is_dir {
                if visited.insert(p.clone()) {
                    queue.push_back(p);
                }
            } else {
                bytes = bytes.saturating_add(e.size.max(0));
                files += 1;
            }
        }
    }
    Ok((bytes, files))
}

fn render_delete_multistatus(
    path: &str,
    failures: &[(Option<UpstreamId>, StatusCode, String)],
) -> String {
    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<D:multistatus xmlns:D=\"DAV:\">\n",
    );
    for (id, code, reason) in failures {
        let storage = id
            .as_ref()
            .map_or_else(|| "unknown".to_string(), |i| i.to_string());
        let status_line = format!(
            "HTTP/1.1 {} {}",
            code.as_u16(),
            code.canonical_reason().unwrap_or("Error")
        );
        let href = crate::xml::format_href(&normalize_path(path), false);
        xml.push_str(&format!(
            "<D:response><D:href>{}</D:href><D:status>{}</D:status><D:error><D:message>storage {storage}: {}</D:message></D:error></D:response>\n",
            xml_escape(&href),
            xml_escape(&status_line),
            xml_escape(reason)
        ));
    }
    xml.push_str("</D:multistatus>");
    xml
}

// ---------------------------------------------------------------------------
// MKCOL
// ---------------------------------------------------------------------------

/// MKCOL：向“拥有父目录的全部节点”扇出；已存在 405，父目录不存在 409。
///
/// 目录只在能看到父目录的节点上创建：父目录不存在的节点必然 409，
/// 因此不能用容量 pick 选出单个节点。全部失败时返回首个失败状态。
pub async fn mkcol(ctx: &Arc<AppContext>, request: Request<Body>) -> Response {
    let Some(path) = resolve_dav_path(request.uri().path()) else {
        return status_response(StatusCode::NOT_FOUND);
    };
    if path == "/" {
        return status_response(StatusCode::METHOD_NOT_ALLOWED);
    }
    let headers = request.headers().clone();
    if lock_check(ctx, &path, &headers) {
        return status_response(StatusCode::LOCKED);
    }
    // RFC 4918 §9.3.1: MKCOL 请求体不是服务器能理解的格式时返回 415。
    let body = match to_bytes(request.into_body(), 1024 * 1024).await {
        Ok(body) => body,
        Err(_) => return status_response(StatusCode::BAD_REQUEST),
    };
    if !body.is_empty() {
        return status_response(StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }

    let entries = match discover_all(ctx, &path, "0").await {
        Ok(entries) => entries,
        Err(status) => return status_response(status),
    };
    if !entries.is_empty() {
        return status_response(StatusCode::METHOD_NOT_ALLOWED);
    }

    let owners: Vec<UpstreamId> = match path_parent(&path) {
        None => ctx.clients.iter().map(|c| c.id().clone()).collect(),
        Some(parent) => {
            let entries = match discover_all(ctx, &parent, "0").await {
                Ok(entries) => entries,
                Err(status) => return status_response(status),
            };
            index_entries(entries, &parent)
                .into_iter()
                .filter(|(_, e)| e.is_dir)
                .map(|(id, _)| id)
                .collect()
        }
    };
    if owners.is_empty() {
        return status_response(StatusCode::CONFLICT);
    }

    let mut handles = Vec::with_capacity(owners.len());
    for id in &owners {
        let Some(client) = ctx.clients.iter().find(|c| c.id() == id).cloned() else {
            continue;
        };
        let p = path.clone();
        handles.push(tokio::spawn(async move {
            let result = client
                .request_stream(dav_method("MKCOL"), &p, HeaderMap::new(), Body::empty())
                .await;
            (client.id().clone(), result)
        }));
    }

    let mut created: Vec<UpstreamId> = Vec::new();
    let mut first_failure: Option<StatusCode> = None;
    for h in handles {
        match h.await {
            Ok((id, Ok(up))) if up.status.is_success() => created.push(id),
            Ok((id, Ok(up))) => {
                logger::log(
                    logger::Level::Warn,
                    "DAV",
                    &format!("MKCOL {path} on storage {id} failed: {}", up.status),
                );
                if first_failure.is_none() {
                    first_failure = Some(up.status);
                }
            }
            Ok((id, Err(e))) => {
                logger::log(
                    logger::Level::Warn,
                    "DAV",
                    &format!("MKCOL {path} on storage {id} failed: {e}"),
                );
                if first_failure.is_none() {
                    first_failure = Some(StatusCode::BAD_GATEWAY);
                }
            }
            Err(e) => {
                logger::log(
                    logger::Level::Warn,
                    "DAV",
                    &format!("MKCOL {path} task failed: {e}"),
                );
                if first_failure.is_none() {
                    first_failure = Some(StatusCode::BAD_GATEWAY);
                }
            }
        }
    }

    if let Some(status) = first_failure {
        // 部分成功时回滚，避免聚合视图只在一部分节点上凭空多出目录。
        for id in created {
            if let Some(client) = ctx.clients.iter().find(|c| c.id() == &id) {
                delete_upstream(client, &path).await;
            }
        }
        return status_response(status);
    }
    status_response(StatusCode::CREATED)
}

fn path_parent(path: &str) -> Option<String> {
    let p = normalize_path(path);
    if p == "/" {
        return None;
    }
    match p.rfind('/') {
        Some(0) => Some("/".to_string()),
        Some(i) => Some(p[..i].to_string()),
        None => Some("/".to_string()),
    }
}

// ---------------------------------------------------------------------------
// MOVE / COPY
// ---------------------------------------------------------------------------

/// `Overwrite` 头是否为 `F`（RFC 4918 §10.6，缺省为 `T`）。
fn overwrite_forbidden(headers: &HeaderMap) -> bool {
    headers
        .get("overwrite")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.trim().eq_ignore_ascii_case("F"))
        .unwrap_or(false)
}

/// MOVE/COPY：在源存在的每个节点上执行同节点操作，再把目标从没有源的节点上清掉。
///
/// 文件在聚合视图中只有一个 winner，目录却可能是多节点并集；只在 winner 上
/// 执行会让目录内容丢失。这里先完整预检（源/目标父目录/子树大小），再并发执行，
/// 最后按每个节点的实际变化更新统计。
pub async fn move_copy(ctx: &Arc<AppContext>, request: Request<Body>, is_move: bool) -> Response {
    let Some(src) = resolve_dav_path(request.uri().path()) else {
        return status_response(StatusCode::NOT_FOUND);
    };
    let headers = request.headers().clone();
    let Some(dest_header) = headers.get("destination").and_then(|v| v.to_str().ok()) else {
        return (StatusCode::BAD_REQUEST, "Missing Destination header").into_response();
    };
    let dest = match destination_path_for(dest_header, &headers) {
        Ok(dest) => dest,
        Err(status) => return status_response(status),
    };
    if src == "/" || dest == "/" || src == dest {
        return status_response(StatusCode::FORBIDDEN);
    }
    if dest.starts_with(&format!("{}/", src.trim_end_matches('/'))) {
        return status_response(StatusCode::FORBIDDEN);
    }
    let overwrite_f = overwrite_forbidden(&headers);
    let depth = headers
        .get("depth")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .map(str::to_ascii_lowercase);
    let copy_depth_zero = !is_move && depth.as_deref() == Some("0");
    if let Some(d) = &depth
        && !is_move
        && d != "0"
        && d != "infinity"
    {
        return status_response(StatusCode::BAD_REQUEST);
    }

    let (first, second) = if src < dest {
        (src.clone(), dest.clone())
    } else {
        (dest.clone(), src.clone())
    };
    let _lock_first = PathLock::acquire(ctx.write_locks.clone(), &first).await;
    let _lock_second = PathLock::acquire(ctx.write_locks.clone(), &second).await;
    // COPY 只读取源；源上的写锁不阻止复制。MOVE 会删除源，仍须检查源锁。
    // 目标覆盖目录时，其子树中的锁同样阻止写入。
    if (is_move && lock_check_deep(ctx, &src, &headers)) || lock_check_deep(ctx, &dest, &headers) {
        return status_response(StatusCode::LOCKED);
    }

    // 源/目标完整预检。任何节点发现失败都中止，不做半套操作。
    let src_entries = match discover_all(ctx, &src, "0").await {
        Ok(entries) => index_entries(entries, &src),
        Err(status) => return status_response(status),
    };
    if src_entries.is_empty() {
        return status_response(StatusCode::NOT_FOUND);
    }
    let dest_entries = match discover_all(ctx, &dest, "0").await {
        Ok(entries) => index_entries(entries, &dest),
        Err(status) => return status_response(status),
    };
    if overwrite_f && !dest_entries.is_empty() {
        return status_response(StatusCode::PRECONDITION_FAILED);
    }
    let Some(winner) = src_entries.values().min_by(|a, b| {
        (!a.is_dir, a.mtime, a.storage_id.as_ref()).cmp(&(
            !b.is_dir,
            b.mtime,
            b.storage_id.as_ref(),
        ))
    }) else {
        return status_response(StatusCode::NOT_FOUND);
    };
    if let Some(code) = conditional::check_write(&headers, Some(winner)) {
        return status_response(code);
    }
    if let Some(code) = if_precondition(ctx, &src, &headers, Some(winner)) {
        return status_response(code);
    }

    // 每个有源的节点，目标父目录必须存在；否则上游之间会一半成功一半 409。
    let dest_parent = match path_parent(&dest) {
        Some(parent) => parent,
        None => return status_response(StatusCode::CONFLICT),
    };
    let parent_entries = match discover_all(ctx, &dest_parent, "0").await {
        Ok(entries) => index_entries(entries, &dest_parent),
        Err(status) => return status_response(status),
    };
    for id in src_entries.keys() {
        if !parent_entries.get(id).is_some_and(|e| e.is_dir) {
            return status_response(StatusCode::CONFLICT);
        }
    }

    // 预算每个节点的源/目标子树大小；目录必须递归，否则统计只按顶层条目。
    let mut src_metrics: HashMap<UpstreamId, (i64, i64)> = HashMap::new();
    for (id, entry) in &src_entries {
        let Some(client) = ctx.clients.iter().find(|c| c.id() == id) else {
            continue;
        };
        let metrics = if entry.is_dir {
            match collect_subtree(client, &src).await {
                Ok(v) => v,
                Err(e) => return error_response(e),
            }
        } else {
            (entry.size.max(0), 1)
        };
        src_metrics.insert(id.clone(), metrics);
    }
    let mut dest_metrics: HashMap<UpstreamId, (i64, i64)> = HashMap::new();
    for (id, entry) in &dest_entries {
        let Some(client) = ctx.clients.iter().find(|c| c.id() == id) else {
            continue;
        };
        let metrics = if entry.is_dir {
            match collect_subtree(client, &dest).await {
                Ok(v) => v,
                Err(e) => return error_response(e),
            }
        } else {
            (entry.size.max(0), 1)
        };
        dest_metrics.insert(id.clone(), metrics);
    }

    let method = if is_move {
        dav_method("MOVE")
    } else {
        dav_method("COPY")
    };
    let mut handles = Vec::with_capacity(src_entries.len());
    for (id, entry) in &src_entries {
        let Some(client) = ctx.clients.iter().find(|c| c.id() == id).cloned() else {
            continue;
        };
        let id = id.clone();
        let src_path = src.clone();
        let method = method.clone();
        let upstream_dest = upstream_destination_url(client.endpoint(), &dest);
        let depth = if is_move { None } else { depth.clone() };
        let is_dir = entry.is_dir;
        handles.push(tokio::spawn(async move {
            let mut fwd = HeaderMap::new();
            if let Ok(value) = HeaderValue::from_str(&upstream_dest) {
                fwd.insert("destination", value);
            }
            fwd.insert(
                "overwrite",
                HeaderValue::from_static(if overwrite_f { "F" } else { "T" }),
            );
            if let Some(depth) = depth
                && let Ok(value) = HeaderValue::from_str(&depth)
            {
                fwd.insert("depth", value);
            }
            let result = client
                .request_stream(method, &src_path, fwd, Body::empty())
                .await;
            (id, is_dir, result)
        }));
    }

    let mut failures: Vec<(Option<UpstreamId>, StatusCode, String)> = Vec::new();
    let mut ok_nodes: Vec<UpstreamId> = Vec::new();
    for h in handles {
        match h.await {
            Ok((id, _, Ok(up))) if up.status.is_success() => ok_nodes.push(id),
            Ok((id, _, Ok(up))) => failures.push((
                Some(id),
                up.status,
                up.status.canonical_reason().unwrap_or("Error").to_string(),
            )),
            Ok((id, _, Err(e))) => failures.push((
                Some(id),
                StatusCode::BAD_GATEWAY,
                format!("network error: {e}"),
            )),
            Err(e) => failures.push((None, StatusCode::BAD_GATEWAY, format!("task failed: {e}"))),
        }
    }

    // 清理“源不存在但目标存在”的节点：目标应是源并集的镜像。
    for id in dest_entries.keys() {
        if src_entries.contains_key(id) {
            continue;
        }
        let Some(client) = ctx.clients.iter().find(|c| c.id() == id).cloned() else {
            continue;
        };
        let result = client
            .request_stream(dav_method("DELETE"), &dest, HeaderMap::new(), Body::empty())
            .await;
        match result {
            Ok(up) if up.status.is_success() || up.status == StatusCode::NOT_FOUND => {
                if let Some((bytes, files)) = dest_metrics.get(id)
                    && (*bytes != 0 || *files != 0)
                {
                    ctx.stats.adjust(id, -*bytes, -*files).await;
                    ctx.balancer.release(id, *bytes);
                }
            }
            Ok(up) => failures.push((
                Some(id.clone()),
                up.status,
                format!("destination cleanup failed: {}", up.status),
            )),
            Err(e) => failures.push((
                Some(id.clone()),
                StatusCode::BAD_GATEWAY,
                format!("destination cleanup failed: {e}"),
            )),
        }
    }

    // 记账：MOVE 净减少目标旧子树；COPY 净增加源子树并扣除目标旧子树。
    for id in &ok_nodes {
        if !src_entries.contains_key(id) {
            continue;
        }
        let (src_bytes, src_files) = src_metrics.get(id).copied().unwrap_or((0, 0));
        let (old_bytes, old_files) = dest_metrics.get(id).copied().unwrap_or((0, 0));
        let (bytes_delta, files_delta) = if is_move || copy_depth_zero {
            (-old_bytes, -old_files)
        } else {
            (src_bytes - old_bytes, src_files - old_files)
        };
        if bytes_delta != 0 || files_delta != 0 {
            ctx.stats.adjust(id, bytes_delta, files_delta).await;
        }
        if bytes_delta > 0 {
            ctx.balancer.add_used(id, bytes_delta);
        } else if bytes_delta < 0 {
            ctx.balancer.release(id, -bytes_delta);
        }
    }

    if !failures.is_empty() {
        let mut resp = StatusCode::MULTI_STATUS.into_response();
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/xml; charset=utf-8"),
        );
        *resp.body_mut() = Body::from(render_delete_multistatus(&dest, &failures));
        return resp;
    }
    // 属性跟随资源：MOVE 迁移源（含子树）并覆盖目标；COPY 按 Depth 只复制根或整棵子树。
    if is_move {
        ctx.stats.move_properties(&src, &dest).await;
    } else {
        ctx.stats
            .copy_properties(&src, &dest, !copy_depth_zero)
            .await;
    }
    // 目标原本不存在时 MOVE/COPY 返回 201，覆盖已存在目标返回 204。
    if dest_entries.is_empty() {
        status_response(StatusCode::CREATED)
    } else {
        status_response(StatusCode::NO_CONTENT)
    }
}

/// 用上游 endpoint 拼接 Destination：保留 scheme://host，替换路径部分。
fn upstream_destination_url(endpoint: &url::Url, dest: &str) -> String {
    if dest == "/" {
        let mut url = endpoint.clone();
        url.set_query(None);
        url.set_fragment(None);
        return url.to_string();
    }
    let mut url = endpoint.clone();
    // base path 保持配置里的编码形式；dest 是内部已解码路径，必须重新编码，
    // 否则字面 `%20` 会被 `set_path` 当作已有转义而 collide。
    let base_path = url.path().trim_end_matches('/').to_string();
    let encoded_dest = crate::upstream::encode_path(&normalize_path(dest));
    url.set_path(&format!("{base_path}{encoded_dest}"));
    url.set_query(None);
    url.set_fragment(None);
    url.to_string()
}

// ---------------------------------------------------------------------------
// PROPPATCH
// ---------------------------------------------------------------------------

/// PROPPATCH：持久化 dead properties；live 属性按 403 拒绝。
pub async fn proppatch(ctx: &Arc<AppContext>, request: Request<Body>) -> Response {
    let Some(path) = resolve_dav_path(request.uri().path()) else {
        return status_response(StatusCode::NOT_FOUND);
    };
    let headers = request.headers().clone();
    let _path_lock = PathLock::acquire(ctx.write_locks.clone(), &path).await;
    if lock_check(ctx, &path, &headers) {
        return status_response(StatusCode::LOCKED);
    }
    let body = match to_bytes(request.into_body(), 1024 * 1024).await {
        Ok(b) => b,
        Err(_) => return status_response(StatusCode::BAD_REQUEST),
    };
    let ops = match crate::xml::parse_proppatch(&body) {
        Ok(ops) => ops,
        Err(e) => {
            logger::log(
                logger::Level::Warn,
                "DAV",
                &format!("invalid PROPPATCH body: {e}"),
            );
            return (StatusCode::BAD_REQUEST, "Invalid PROPPATCH body").into_response();
        }
    };
    let existing = match discover_winner(ctx, &path).await {
        Ok(existing) => existing,
        Err(status) => return status_response(status),
    };
    if existing.is_none() && path != "/" {
        return status_response(StatusCode::NOT_FOUND);
    }
    if let Some(code) = conditional::check_write(&headers, existing.as_ref().map(|(_, e)| e)) {
        return status_response(code);
    }
    if let Some(code) = if_precondition(ctx, &path, &headers, existing.as_ref().map(|(_, e)| e)) {
        return status_response(code);
    }

    let protected = [
        "getcontentlength",
        "getetag",
        "getlastmodified",
        "resourcetype",
        "creationdate",
        "displayname",
        "lockdiscovery",
        "supportedlock",
        "quota-used-bytes",
        "quota-available-bytes",
    ];
    let mut current = ctx.stats.properties_for(&path);
    let mut names = Vec::with_capacity(ops.len());
    for op in &ops {
        let (ns, local) = crate::xml::prop_key_parts(&op.name);
        names.push(op.name.clone());
        // 受保护属性只针对 DAV 命名空间；其它命名空间的同名属性是普通 dead property。
        if ns == crate::xml::DAV_NAMESPACE
            && protected.iter().any(|p| p.eq_ignore_ascii_case(local))
        {
            continue;
        }
        match &op.value {
            Some(value) => {
                current.insert(op.name.clone(), value.clone());
            }
            None => {
                current.remove(&op.name);
            }
        }
    }
    ctx.stats.set_properties(&path, current).await;

    let xml = render_proppatch_multistatus(&path, &names, protected.as_slice());
    let mut resp = StatusCode::MULTI_STATUS.into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/xml; charset=utf-8"),
    );
    *resp.body_mut() = Body::from(xml);
    resp
}

// ---------------------------------------------------------------------------
// LOCK / UNLOCK
// ---------------------------------------------------------------------------

/// LOCK：空 body 为刷新；有 body 为新锁。未映射 URL 按 RFC 4918 创建空资源。
pub async fn lock(ctx: &Arc<AppContext>, request: Request<Body>) -> Response {
    let Some(raw_path) = resolve_dav_path(request.uri().path()) else {
        return status_response(StatusCode::NOT_FOUND);
    };
    let path = normalize_path(&raw_path);
    let headers = request.headers().clone();
    let depth_infinity = headers
        .get("depth")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.eq_ignore_ascii_case("infinity"))
        .unwrap_or(true);
    let timeout = parse_timeout(
        headers
            .get("timeout")
            .and_then(|v| v.to_str().ok())
            .unwrap_or(""),
    );
    let body = match to_bytes(request.into_body(), 64 * 1024).await {
        Ok(b) => b,
        Err(_) => return status_response(StatusCode::BAD_REQUEST),
    };

    if body.is_empty() {
        let Some(token) = extract_tokens(&headers).into_iter().next() else {
            return (StatusCode::BAD_REQUEST, "Missing lock token for refresh").into_response();
        };
        let mut locks = match ctx.locks.lock() {
            Ok(g) => g,
            Err(_) => return status_response(StatusCode::INTERNAL_SERVER_ERROR),
        };
        // 直接刷新精确路径的锁，也允许通过子路径刷新覆盖它的 Depth:infinity 祖先锁。
        let now = Instant::now();
        let mut target: Option<(String, usize)> = None;
        for (root, entries) in locks.iter() {
            let covers = root == &path || entries.iter().any(|l| lock_covers(root, l, &path));
            if covers
                && let Some(index) = entries
                    .iter()
                    .position(|l| l.token == token && !lock_expired(l, now))
            {
                target = Some((root.clone(), index));
                break;
            }
        }
        let refreshed = target.and_then(|(root, index)| {
            locks
                .get_mut(&root)
                .and_then(|entries| entries.get_mut(index))
        });
        match refreshed {
            Some(lock) => {
                lock.expires_at = Some(now + timeout);
                let lock = lock.clone();
                drop(locks);
                lock_response(&lock, StatusCode::OK)
            }
            None => status_response(StatusCode::PRECONDITION_FAILED),
        }
    } else {
        let Some(scope) = parse_lock_scope(&body) else {
            return status_response(StatusCode::BAD_REQUEST);
        };
        let owner = extract_owner(&body);

        let existing = match discover_winner(ctx, &path).await {
            Ok(existing) => existing,
            Err(status) => return status_response(status),
        };
        let mut created = false;
        if existing.is_none() {
            if path.ends_with('/') || path == "/" {
                return status_response(StatusCode::CONFLICT);
            }
            let Some(parent) = path_parent(&path) else {
                return status_response(StatusCode::CONFLICT);
            };
            let parent_entries = match discover_all(ctx, &parent, "0").await {
                Ok(entries) => index_entries(entries, &parent),
                Err(status) => return status_response(status),
            };
            let Some((id, _)) = parent_entries
                .iter()
                .filter(|(_, e)| e.is_dir)
                .min_by(|a, b| a.0.cmp(b.0))
            else {
                return status_response(StatusCode::CONFLICT);
            };
            let Some(client) = ctx.clients.iter().find(|c| c.id() == id).cloned() else {
                return status_response(StatusCode::BAD_GATEWAY);
            };
            let mut fwd = HeaderMap::new();
            fwd.insert(header::CONTENT_LENGTH, HeaderValue::from_static("0"));
            match client
                .request_stream(dav_method("PUT"), &path, fwd, Body::empty())
                .await
            {
                Ok(up) if up.status.is_success() => {
                    created = true;
                    ctx.stats.adjust(id, 0, 1).await;
                }
                Ok(up) => return status_response(up.status),
                Err(e) => return error_response(e),
            }
        }

        let now = Instant::now();
        let mut locks = match ctx.locks.lock() {
            Ok(g) => g,
            Err(_) => return status_response(StatusCode::INTERNAL_SERVER_ERROR),
        };
        // 新锁与已生效的锁冲突：独占与任何锁冲突；共享与独占冲突。
        // Depth:infinity 还覆盖路径下方所有锁。
        let descendant_prefix = format!("{}/", path.trim_end_matches('/'));
        for (root, entries) in locks.iter() {
            let root = normalize_path(root);
            for lock in entries {
                if lock_expired(lock, now) {
                    continue;
                }
                let new_lock_covers = Lock {
                    token: String::new(),
                    owner: None,
                    expires_at: None,
                    depth_zero: !depth_infinity,
                    scope,
                };
                let overlaps = root == path
                    || lock_covers(&root, lock, &path)
                    || lock_covers(&path, &new_lock_covers, &root)
                    || (depth_infinity && root.starts_with(&descendant_prefix));
                if !overlaps {
                    continue;
                }
                if scope == LockScope::Exclusive || lock.scope == LockScope::Exclusive {
                    return status_response(StatusCode::LOCKED);
                }
            }
        }
        let lock = Lock {
            token: format!("urn:uuid:{}", uuid_v4()),
            owner: Some(owner),
            expires_at: Some(now + timeout),
            depth_zero: !depth_infinity,
            scope,
        };
        locks.entry(path.clone()).or_default().push(lock.clone());
        drop(locks);
        lock_response(
            &lock,
            if created {
                StatusCode::CREATED
            } else {
                StatusCode::OK
            },
        )
    }
}

fn parse_lock_scope(body: &[u8]) -> Option<LockScope> {
    let text = String::from_utf8_lossy(body).to_ascii_lowercase();
    if text.contains("<d:shared") || text.contains("<shared") {
        Some(LockScope::Shared)
    } else if text.contains("<d:exclusive") || text.contains("<exclusive") {
        Some(LockScope::Exclusive)
    } else {
        None
    }
}

fn lock_response(lock: &Lock, status: StatusCode) -> Response {
    let mut resp = status.into_response();
    resp.headers_mut().insert(
        "Lock-Token",
        HeaderValue::from_str(&format!("<{}>", lock.token)).unwrap_or(HeaderValue::from_static("")),
    );
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/xml; charset=utf-8"),
    );
    let info = crate::xml::LockInfo {
        token: lock.token.clone(),
        exclusive: lock.scope == LockScope::Exclusive,
        depth_zero: lock.depth_zero,
        owner: lock.owner.clone(),
        timeout_secs: lock
            .expires_at
            .map_or(300, |e| e.duration_since(Instant::now()).as_secs().max(1)),
    };
    let xml = format!(
        "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<D:prop xmlns:D=\"DAV:\"><D:lockdiscovery>\n{}</D:lockdiscovery></D:prop>",
        crate::xml::render_activelock(&info, 0)
    );
    *resp.body_mut() = Body::from(xml);
    resp
}

/// UNLOCK：token 不匹配或不存在返回 409。
pub async fn unlock(ctx: &Arc<AppContext>, request: Request<Body>) -> Response {
    let Some(raw_path) = resolve_dav_path(request.uri().path()) else {
        return status_response(StatusCode::NOT_FOUND);
    };
    let path = normalize_path(&raw_path);
    let Some(token) = extract_tokens(request.headers()).into_iter().next() else {
        return (StatusCode::BAD_REQUEST, "Missing Lock-Token header").into_response();
    };
    let mut locks = match ctx.locks.lock() {
        Ok(g) => g,
        Err(_) => return status_response(StatusCode::INTERNAL_SERVER_ERROR),
    };
    let Some(entries) = locks.get_mut(&path) else {
        return status_response(StatusCode::CONFLICT);
    };
    let before = entries.len();
    entries.retain(|lock| lock.token != token);
    let removed = entries.len() != before;
    if entries.is_empty() {
        locks.remove(&path);
    }
    if removed {
        status_response(StatusCode::NO_CONTENT)
    } else {
        status_response(StatusCode::CONFLICT)
    }
}

fn parse_timeout(header: &str) -> Duration {
    let h = header.trim();
    if h.eq_ignore_ascii_case("infinite") {
        return Duration::from_secs(300);
    }
    let secs = h
        .strip_prefix("Second-")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(300);
    Duration::from_secs(secs.clamp(1, 86400))
}

fn extract_owner(body: &[u8]) -> String {
    let text = String::from_utf8_lossy(body);
    let lower = text.to_ascii_lowercase();
    let Some(start) = lower.find("<") else {
        return "unknown".to_string();
    };
    // 找到任意前缀的 <...owner> 开标签。
    let mut idx = 0;
    while let Some(open) = lower[idx..].find('<') {
        let open = idx + open;
        let Some(close) = lower[open..].find('>') else {
            break;
        };
        let close = open + close;
        let tag = &lower[open + 1..close];
        if tag.trim_end_matches('/').ends_with("owner") && !tag.starts_with('/') {
            let content_start = close + 1;
            let end_tag = format!("</{}>", tag.split_whitespace().next().unwrap_or("owner"));
            if let Some(end) = lower[content_start..].find(&end_tag) {
                let inner = &text[content_start..content_start + end];
                let stripped = inner
                    .replace("<D:href>", "")
                    .replace("</D:href>", "")
                    .replace("<href>", "")
                    .replace("</href>", "");
                let trimmed = stripped.trim();
                if !trimmed.is_empty() {
                    return trimmed.to_string();
                }
            }
        }
        idx = close + 1;
    }
    let _ = start;
    "unknown".to_string()
}
/// UUID v4：由 `RandomState` 派生的 128 位随机数（SipHash 密钥随机），
/// 拼接时间戳、进程内计数器与 pid 作为输入，保证同进程内不重复。
fn uuid_v4() -> String {
    use std::hash::{BuildHasher, Hasher};
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    let c = COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut h1 = std::collections::hash_map::RandomState::new().build_hasher();
    h1.write_u64(nanos);
    h1.write_u64(c);
    h1.write_u32(std::process::id());
    let a = h1.finish();
    let mut h2 = std::collections::hash_map::RandomState::new().build_hasher();
    h2.write_u64(a);
    h2.write_u64(nanos ^ c.rotate_left(17));
    let b = h2.finish();
    let hi = ((a as u128) << 64) | b as u128;
    let hi = (hi & !(0xf000u128 << 64)) | (0x4000u128 << 64); // version 4
    let hi = (hi & !(0x3u128 << 62)) | (0x2u128 << 62); // RFC 4122 variant
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        (hi >> 96) as u32,
        (hi >> 80) as u16,
        (hi >> 64) as u16,
        (hi >> 48) as u16,
        (hi & 0xffff_ffff_ffff) as u64
    )
}

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

// ---------------------------------------------------------------------------
// 单元测试
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    use crate::balance::Balancer;
    use crate::config::{Capacity, Config};
    use crate::stats::Stats;

    fn entry(id: &str, dir: bool, secs: i64) -> DavEntry {
        DavEntry {
            storage_id: Some(UpstreamId::new(id).unwrap()),
            path: "/a".into(),
            href: "/dav/a".into(),
            is_dir: dir,
            size: 10,
            mtime: chrono::Utc.timestamp_opt(secs, 0).single(),
            etag: None,
            content_type: None,
        }
    }

    #[tokio::test]
    async fn path_lock_prunes_table_after_release() {
        let table: Arc<tokio::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> =
            Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        {
            let _lock = PathLock::acquire(table.clone(), "/a").await;
            assert_eq!(table.lock().await.len(), 1);
        }
        // 最后一个持有者释放后，空条目应被清理，避免按路径无界增长。
        assert!(table.lock().await.is_empty());
    }

    #[tokio::test]
    async fn path_lock_serializes_same_path() {
        let table: Arc<tokio::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> =
            Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let first = PathLock::acquire(table.clone(), "/a").await;
        let second = tokio::spawn({
            let table = table.clone();
            async move { PathLock::acquire(table, "/a").await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        // 第二个请求应阻塞在同一个路径锁上，还不应持有锁。
        assert!(!second.is_finished());
        drop(first);
        assert!(second.await.is_ok());
    }

    #[test]
    fn normalize_path_variants() {
        assert_eq!(normalize_path("/dav/a/b"), "/dav/a/b");
        assert_eq!(normalize_path("/a/./b/../c"), "/a/c");
        assert_eq!(normalize_path(""), "/");
        assert_eq!(normalize_path("//a//b/"), "/a/b");
    }

    #[test]
    fn resolve_dav_path_strips_prefix() {
        assert_eq!(resolve_dav_path("/dav").as_deref(), Some("/"));
        assert_eq!(
            resolve_dav_path("/dav/foo/bar").as_deref(),
            Some("/foo/bar")
        );
        // 只剥离一次前缀：聚合路径里本就存在的 `/dav` 段必须保留。
        assert_eq!(resolve_dav_path("/dav/dav/x").as_deref(), Some("/dav/x"));
        // 百分号解码按段进行，`%20` 还原为空格。
        assert_eq!(resolve_dav_path("/dav/a%20b").as_deref(), Some("/a b"));
        // 越界路径返回 None。
        assert_eq!(resolve_dav_path("/dav/../x"), None);
        assert_eq!(resolve_dav_path("/other/x"), None);
        // 先规范化再剥前缀：`..` 已在完整路径上折叠，不会重组出 `/dav/x`。
        assert_eq!(
            resolve_dav_path("/dav/a/../dav/x").as_deref(),
            Some("/dav/x")
        );
    }

    #[test]
    fn destination_path_parses_absolute_uri() {
        assert_eq!(
            destination_path("http://host/dav/foo").as_deref(),
            Some("/foo")
        );
        assert_eq!(
            destination_path("http://h/dav/a/b").as_deref(),
            Some("/a/b")
        );
        assert_eq!(destination_path("/dav/a/b").as_deref(), Some("/a/b"));
        assert_eq!(destination_path("").as_deref(), None);
        // 非 /dav 命名空间一律拒绝，不能再当作普通路径透传。
        assert_eq!(destination_path("/foo/davbar/x").as_deref(), None);
        assert_eq!(destination_path("/davbar").as_deref(), None);
        assert_eq!(destination_path("/dav").as_deref(), Some("/"));
        // 相对形式拒绝。
        assert_eq!(destination_path("foo/bar"), None);
        assert_eq!(destination_path("../dav/x"), None);
    }

    #[test]
    fn winner_rules() {
        assert!(winner_prefers(
            &entry("2", true, 0),
            &entry("1", false, 100)
        ));
        assert!(winner_prefers(
            &entry("2", false, 100),
            &entry("1", false, 50)
        ));
        assert!(!winner_prefers(
            &entry("2", false, 50),
            &entry("1", false, 100)
        ));
        assert!(winner_prefers(
            &entry("1", false, 100),
            &entry("2", false, 100)
        ));
    }

    #[test]
    fn merge_entries_dedups() {
        let merged = merge_entries(vec![
            entry("2", false, 100),
            entry("1", false, 200),
            entry("3", true, 0),
        ]);
        assert_eq!(merged.len(), 1);
        assert!(merged[0].is_dir);
        assert_eq!(
            merged[0].storage_id.as_ref().map(UpstreamId::as_str),
            Some("3")
        );
    }

    #[test]
    fn parse_timeout_variants() {
        assert_eq!(parse_timeout("Second-120").as_secs(), 120);
        assert_eq!(parse_timeout("infinite").as_secs(), 300);
        assert_eq!(parse_timeout("").as_secs(), 300);
        assert_eq!(parse_timeout("Second-999999").as_secs(), 86400);
    }

    #[test]
    fn lock_manager_basic_flow() {
        let locks = Mutex::new(HashMap::new());
        let l = Lock {
            token: "tok".into(),
            owner: Some("alice".into()),
            expires_at: Some(Instant::now() + Duration::from_secs(300)),
            depth_zero: true,
            scope: LockScope::Exclusive,
        };
        locks.lock().unwrap().insert("/a".into(), vec![l]);
        assert!(is_locked(&locks, "/a", &HeaderMap::new()));
        let mut h = HeaderMap::new();
        h.insert("if", "(<urn:tok>)".parse().unwrap());
        locks.lock().unwrap().get_mut("/a").unwrap()[0].token = "urn:tok".into();
        assert!(!is_locked(&locks, "/a", &h));
        // 祖先 infinity 锁
        locks.lock().unwrap().insert(
            "/".into(),
            vec![Lock {
                token: "roottok".into(),
                owner: None,
                expires_at: Some(Instant::now() + Duration::from_secs(300)),
                depth_zero: false,
                scope: LockScope::Exclusive,
            }],
        );
        assert!(is_locked(&locks, "/a/b", &HeaderMap::new()));
    }

    #[test]
    fn extract_tokens_from_headers() {
        let mut h = HeaderMap::new();
        h.insert("lock-token", "<urn:uuid:abc>".parse().unwrap());
        assert_eq!(extract_tokens(&h), vec!["urn:uuid:abc"]);
        h.insert("if", "(<urn:uuid:def>)".parse().unwrap());
        let tokens = extract_tokens(&h);
        assert!(tokens.contains(&"urn:uuid:abc".to_string()));
        assert!(tokens.contains(&"urn:uuid:def".to_string()));
    }

    #[test]
    fn overwrite_header_defaults_to_true() {
        assert!(!overwrite_forbidden(&HeaderMap::new()));
        let mut h = HeaderMap::new();
        h.insert("overwrite", "F".parse().unwrap());
        assert!(overwrite_forbidden(&h));
        h.insert("overwrite", "f".parse().unwrap());
        assert!(overwrite_forbidden(&h));
        h.insert("overwrite", "T".parse().unwrap());
        assert!(!overwrite_forbidden(&h));
    }

    #[test]
    fn render_proppatch_protected() {
        let props = vec!["getetag".to_string(), "custom".to_string()];
        let xml = render_proppatch_multistatus("/a", &props, &["getetag"]);
        assert!(xml.contains("403 Forbidden"));
        assert!(xml.contains("200 OK"));
        assert!(xml.contains("<D:custom"));
    }

    #[test]
    fn upstream_destination_rewrite() {
        let url = url::Url::parse("http://host:5243/dav/").unwrap();
        assert_eq!(
            upstream_destination_url(&url, "/foo/bar"),
            "http://host:5243/dav/foo/bar"
        );
        assert_eq!(upstream_destination_url(&url, "/"), "http://host:5243/dav/");
    }

    #[test]
    fn delete_multistatus_has_entries() {
        let xml = render_delete_multistatus(
            "/a",
            &[(
                Some(UpstreamId::new("2").unwrap()),
                StatusCode::INSUFFICIENT_STORAGE,
                "disk full".into(),
            )],
        );
        assert!(xml.contains("multistatus"));
        assert!(xml.contains("storage 2"));
        // 失败条目必须带真实状态码，而不是一律 502。
        assert!(xml.contains("HTTP/1.1 507 Insufficient Storage"));
        assert!(xml.contains("disk full"));
    }

    #[test]
    fn options_headers() {
        let resp = options();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.headers().get("DAV").unwrap(), "1, 2");
        assert!(
            resp.headers()
                .get(header::ALLOW)
                .unwrap()
                .to_str()
                .unwrap()
                .contains("PROPFIND")
        );
    }

    #[test]
    fn uuid_v4_unique_and_well_formed() {
        let mut seen = HashSet::new();
        for _ in 0..128 {
            let u = uuid_v4();
            assert_eq!(u.len(), 36, "uuid 长度错误: {u}");
            assert!(seen.insert(u.clone()), "uuid 重复: {u}");
            let b = u.as_bytes();
            assert!(matches!(
                (b[8], b[13], b[18], b[23]),
                (b'-', b'-', b'-', b'-')
            ));
            // 版本段（第 3 组）首位固定为 4；变体段（第 4 组）首位为 8/9/a/b。
            assert_eq!(b[14], b'4', "version nibble 错误: {u}");
            assert!(
                matches!(b[19], b'8' | b'9' | b'a' | b'b'),
                "variant 错误: {u}"
            );
            assert!(
                u.chars().all(|c| c == '-' || c.is_ascii_hexdigit()),
                "非法字符: {u}"
            );
        }
    }

    // -----------------------------------------------------------------------
    // MOVE/COPY 记账
    // -----------------------------------------------------------------------

    fn node_id(raw: &str) -> UpstreamId {
        UpstreamId::new(raw).unwrap()
    }

    /// 仅含统计与配额的测试上下文（无上游、无锁、无落盘）。
    async fn test_ctx(nodes: &[(&str, i64, i64)]) -> Arc<AppContext> {
        test_ctx_with_clients(nodes, Vec::new(), true).await
    }

    async fn test_ctx_with_clients(
        nodes: &[(&str, i64, i64)],
        clients: Vec<Arc<UpstreamClient>>,
        fail_on_upstream_error: bool,
    ) -> Arc<AppContext> {
        let dir = tempfile::tempdir().unwrap();
        let stats_path = dir.path().join("data.yml");
        let stats = Arc::new(Stats::load(stats_path.to_str().unwrap()).unwrap());
        let mut balance = Vec::with_capacity(nodes.len());
        for (raw, used, count) in nodes {
            let id = node_id(raw);
            stats.adjust(&id, *used, *count).await;
            balance.push((id, *used, Capacity::Ratio { weight: 1.0 }));
        }
        let config = Config {
            listen: "127.0.0.1:0".into(),
            auth: None,
            proxy: None,
            upstream: Vec::new(),
            scan_interval: None,
            max_requests: 64,
            fail_on_upstream_error,
        };
        Arc::new(AppContext {
            config: Arc::new(config),
            clients,
            stats,
            balancer: Arc::new(Balancer::new(&balance)),
            locks: Arc::new(Mutex::new(HashMap::new())),
            request_limit: None,
            write_locks: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            spool_dir: dir.path().join("spool"),
        })
    }

    fn test_client(raw_id: &str, addr: std::net::SocketAddr) -> Arc<UpstreamClient> {
        let cfg = crate::config::UpstreamConfig {
            id: node_id(raw_id),
            url: format!("http://{addr}/"),
            user: String::new(),
            pass: String::new(),
            capacity: Capacity::Ratio { weight: 1.0 },
            concurrency: 0,
        };
        Arc::new(UpstreamClient::new(&cfg, None).unwrap())
    }

    #[test]
    fn overwrite_on_full_storage_does_not_report_507() {
        let id = node_id("full");
        let balancer = Balancer::new(&[(id.clone(), 100, Capacity::Limit { bytes: 100 })]);
        // 模拟 PUT 覆盖写：pick 前先释放旧的 100 字节，再预留同尺寸新文件。
        balancer.release(&id, 100);
        let picked = balancer
            .pick(100, Some(&id))
            .expect("same-size overwrite must fit");
        assert_eq!(picked, id);
        assert_eq!(
            balancer
                .snapshot()
                .into_iter()
                .find(|n| n.id == id)
                .unwrap()
                .used,
            0
        );
    }

    /// 上游对文件 HEAD 返回 404、但 PROPFIND/GET 正常时，GET/HEAD 仍应成功。
    /// 对应用户报障：PROPFIND 207 可见文件，GET 404。
    #[tokio::test]
    async fn get_serves_file_when_upstream_head_is_404() {
        use axum::Router;
        use axum::response::IntoResponse;
        use axum::routing::any;
        use tokio::net::TcpListener;

        async fn upstream(req: axum::extract::Request) -> impl IntoResponse {
            match (req.method().as_str(), req.uri().path()) {
                ("PROPFIND", "/f.txt") => {
                    let body = r#"<?xml version="1.0"?>
<D:multistatus xmlns:D="DAV:"><D:response><D:href>/f.txt</D:href>
<D:propstat><D:prop><D:resourcetype/><D:getcontentlength>5</D:getcontentlength></D:prop>
<D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response></D:multistatus>"#;
                    (StatusCode::MULTI_STATUS, body).into_response()
                }
                ("HEAD", _) => (StatusCode::NOT_FOUND, "").into_response(),
                ("GET", "/f.txt") => (StatusCode::OK, "hello").into_response(),
                _ => (StatusCode::NOT_FOUND, "").into_response(),
            }
        }

        let app = Router::new().route("/{*path}", any(upstream));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = crate::config::UpstreamConfig {
            id: node_id("up"),
            url: format!("http://{addr}/"),
            user: String::new(),
            pass: String::new(),
            capacity: Capacity::Ratio { weight: 1.0 },
            concurrency: 0,
        };
        let client = Arc::new(crate::upstream::UpstreamClient::new(&cfg, None).unwrap());
        let ctx = test_ctx(&[("up", 0, 0)]).await;
        let ctx = Arc::new(AppContext {
            config: ctx.config.clone(),
            clients: vec![client],
            stats: ctx.stats.clone(),
            balancer: ctx.balancer.clone(),
            locks: ctx.locks.clone(),
            request_limit: None,
            write_locks: ctx.write_locks.clone(),
            spool_dir: ctx.spool_dir.clone(),
        });

        let req = Request::builder()
            .uri("/dav/f.txt")
            .body(Body::empty())
            .unwrap();
        let resp = get_head(&ctx, req, false).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1024).await.unwrap();
        assert_eq!(&body[..], b"hello");

        let req = Request::builder()
            .uri("/dav/f.txt")
            .body(Body::empty())
            .unwrap();
        let resp = get_head(&ctx, req, true).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.headers().get(header::CONTENT_LENGTH).unwrap(), "5");
    }

    /// 上游错误策略：默认任一上游失败即报错；
    /// fail_on_upstream_error=false 时跳过失败上游并返回其余正常上游的数据。
    #[tokio::test]
    async fn upstream_error_policy_controls_partial_reads() {
        use axum::Router;
        use axum::response::IntoResponse;
        use axum::routing::any;
        use tokio::net::TcpListener;

        async fn healthy(req: axum::extract::Request) -> impl IntoResponse {
            match (req.method().as_str(), req.uri().path()) {
                ("PROPFIND", "/f.txt") => {
                    let body = r#"<?xml version="1.0"?>
<D:multistatus xmlns:D="DAV:"><D:response><D:href>/f.txt</D:href>
<D:propstat><D:prop><D:resourcetype/><D:getcontentlength>5</D:getcontentlength></D:prop>
<D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response></D:multistatus>"#;
                    (StatusCode::MULTI_STATUS, body).into_response()
                }
                ("GET", "/f.txt") => (StatusCode::OK, "hello").into_response(),
                _ => (StatusCode::NOT_FOUND, "").into_response(),
            }
        }
        async fn failing(_: axum::extract::Request) -> impl IntoResponse {
            (StatusCode::INTERNAL_SERVER_ERROR, "boom")
        }

        let mut addrs = Vec::new();
        for handler in [any(healthy), any(failing)] {
            let app = Router::new().route("/{*path}", handler);
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            addrs.push(listener.local_addr().unwrap());
            tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
        }
        let clients = vec![test_client("bad", addrs[1]), test_client("ok", addrs[0])];
        let nodes = [("bad", 0, 0), ("ok", 0, 0)];

        // 默认 fail-closed：任一上游 500 则整个请求失败。
        let ctx = test_ctx_with_clients(&nodes, clients.clone(), true).await;
        let resp = propfind(
            &ctx,
            Request::builder()
                .uri("/dav/f.txt")
                .method(dav_method("PROPFIND"))
                .header("depth", "0")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let resp = get_head(
            &ctx,
            Request::builder()
                .uri("/dav/f.txt")
                .body(Body::empty())
                .unwrap(),
            false,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);

        // 忽略失败上游：PROPFIND 与 GET 返回正常上游的数据。
        let ctx = test_ctx_with_clients(&nodes, clients.clone(), false).await;
        let resp = propfind(
            &ctx,
            Request::builder()
                .uri("/dav/f.txt")
                .method(dav_method("PROPFIND"))
                .header("depth", "0")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::MULTI_STATUS);
        let body = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&body).contains("/dav/f.txt"));
        let resp = get_head(
            &ctx,
            Request::builder()
                .uri("/dav/f.txt")
                .body(Body::empty())
                .unwrap(),
            false,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1024).await.unwrap();
        assert_eq!(&body[..], b"hello");

        // 全部上游失败时即使放宽策略也不能伪造数据，必须报错。
        let only_bad = vec![test_client("bad", addrs[1])];
        let ctx = test_ctx_with_clients(&[("bad", 0, 0)], only_bad, false).await;
        let resp = propfind(
            &ctx,
            Request::builder()
                .uri("/dav/f.txt")
                .method(dav_method("PROPFIND"))
                .header("depth", "0")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }
}
