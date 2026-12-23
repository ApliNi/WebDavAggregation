//! WebDAV 路由入口：Basic Auth、方法分发、HTTP 访问日志。
//!
//! 挂载点由父模块提供：`/dav` 与 `/dav/*path`。本模块只处理已经匹配到
//! 这两个路由的请求；其它路径由父模块返回 404。

pub mod conditional;
pub mod discover;
pub mod methods;

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Instant;

use axum::body::Body;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, HeaderValue, Method, Request, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures_util::StreamExt;

use crate::context::AppContext;

const DAV_ALLOW: &str =
    "OPTIONS, GET, HEAD, PUT, DELETE, MKCOL, MOVE, COPY, PROPFIND, PROPPATCH, LOCK, UNLOCK";
use crate::logger;

/// WebDAV 请求统一入口。
///
/// `ConnectInfo` 由 `main.rs` 的 `into_make_service_with_connect_info` 提供，
/// 用于判断直连对端是否为可信代理（见下方 `client_ip`）。
pub async fn handler(
    State(ctx): State<Arc<AppContext>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    request: Request<Body>,
) -> Response {
    let start = Instant::now();
    let method = request.method().clone();
    let path = request.uri().path().to_string();
    let client_ip = client_ip(request.headers(), peer);

    // Basic Auth：配置有 auth 时必须校验，失败返回 401 + WWW-Authenticate。
    // 在排队前校验，避免未认证请求占用并发队列。
    if let Some(auth) = &ctx.config.auth
        && !check_basic_auth(request.headers(), auth)
    {
        let mut resp = (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
        resp.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            HeaderValue::from_static("Basic realm=\"WebDavAggregation\""),
        );
        log_http(&method, resp.status(), &path, start, &client_ip, 0, 0);
        return resp;
    }

    // 聚合器并发闸门：达到上限时排队等待空闲许可，不丢弃请求。
    // 客户端断开时 handler future 被取消，等待中的许可申请会一并取消。
    // permit 会附着到响应 body 上，直到响应体发送完毕才释放。
    let permit = match &ctx.request_limit {
        Some(limit) => Some(
            limit
                .clone()
                .acquire_owned()
                .await
                .expect("request semaphore closed"),
        ),
        None => None,
    };

    let req_body_bytes = request
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    let response = dispatch(&ctx, request).await;

    // 统计响应字节：优先用 Content-Length；axum 0.8 无侵入包装 body 不可行时以 0 计入。
    // 请求体同理按 Content-Length 统计；chunked 请求没有声明长度，记为 0。
    let resp_len = response
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);

    log_http(
        &method,
        response.status(),
        &path,
        start,
        &client_ip,
        req_body_bytes,
        resp_len,
    );

    attach_permit(response, permit)
}

/// 把并发许可附着到响应 body 上：body 流被消费或丢弃时许可才释放，
/// 从而让 `max_requests` 覆盖响应传输阶段，而不只是请求处理阶段。
fn attach_permit(
    response: Response,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
) -> Response {
    let Some(permit) = permit else {
        return response;
    };
    let (parts, body) = response.into_parts();
    let stream = body.into_data_stream().map(move |chunk| {
        let _keep = &permit;
        chunk
    });
    Response::from_parts(parts, Body::from_stream(stream))
}

fn log_http(
    method: &Method,
    status: StatusCode,
    path: &str,
    start: Instant,
    client_ip: &str,
    req_bytes: u64,
    resp_bytes: u64,
) {
    logger::http_log(
        method.as_str(),
        status.as_u16(),
        path,
        start.elapsed(),
        req_bytes.saturating_add(resp_bytes),
        client_ip,
    );
}

/// 按 HTTP 方法分发到各 WebDAV 处理函数；未知方法 405。
async fn dispatch(ctx: &Arc<AppContext>, request: Request<Body>) -> Response {
    let method = request.method().clone();
    match method.as_str() {
        "OPTIONS" => methods::options(),
        "PROPFIND" => methods::propfind(ctx, request).await,
        "PROPPATCH" => methods::proppatch(ctx, request).await,
        "GET" => methods::get_head(ctx, request, false).await,
        "HEAD" => methods::get_head(ctx, request, true).await,
        "PUT" => methods::put(ctx, request).await,
        "DELETE" => methods::delete(ctx, request).await,
        "MKCOL" => methods::mkcol(ctx, request).await,
        "MOVE" => methods::move_copy(ctx, request, true).await,
        "COPY" => methods::move_copy(ctx, request, false).await,
        "LOCK" => methods::lock(ctx, request).await,
        "UNLOCK" => methods::unlock(ctx, request).await,
        _ => {
            let mut resp = (StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed").into_response();
            resp.headers_mut()
                .insert(header::ALLOW, HeaderValue::from_static(DAV_ALLOW));
            resp
        }
    }
}

/// 是否为可信代理地址：仅 loopback 与 IPv4 私网。
fn is_trusted_proxy(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback() || v4.is_private(),
        IpAddr::V6(v6) => v6.is_loopback(),
    }
}

/// 提取客户端 IP：直连对端是可信代理时才采用 X-Forwarded-For / X-Real-IP，
/// 否则一律使用直连对端 IP，避免客户端伪造请求头。
fn client_ip(headers: &HeaderMap, peer: SocketAddr) -> String {
    if !is_trusted_proxy(&peer.ip()) {
        return peer.ip().to_string();
    }
    let forwarded = headers
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(',').next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            headers
                .get("x-real-ip")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        });
    forwarded
        .map(str::to_string)
        .unwrap_or_else(|| peer.ip().to_string())
}

/// Basic Auth 校验：Authorization: Basic <base64(user:pass)>，常量时间比较。
pub(crate) fn check_basic_auth(headers: &HeaderMap, auth: &crate::config::AuthConfig) -> bool {
    let Some(value) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let Some((scheme, encoded)) = value.split_once(' ') else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("basic") {
        return false;
    }
    let Ok(decoded) = base64_decode(encoded.trim()) else {
        return false;
    };
    let Ok(pair) = std::str::from_utf8(&decoded) else {
        return false;
    };
    let Some((user, pass)) = pair.split_once(':') else {
        return false;
    };
    // 用 `&` 而非 `&&`，两条比较始终都执行。
    constant_eq(user.as_bytes(), auth.user.as_bytes())
        & constant_eq(pass.as_bytes(), auth.pass.as_bytes())
}

/// 恒定时间字节比较：长度差异计入累积值，且总是比较到较长一侧的全长，
/// 不做任何提前返回。
fn constant_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    for i in 0..a.len().max(b.len()) {
        diff |= (a.get(i).copied().unwrap_or(0) ^ b.get(i).copied().unwrap_or(0)) as usize;
    }
    diff == 0
}

/// 标准 base64 解码（仅用于 Basic Auth）。
fn base64_decode(s: &str) -> Result<Vec<u8>, ()> {
    fn val(c: u8) -> Result<u8, ()> {
        match c {
            b'A'..=b'Z' => Ok(c - b'A'),
            b'a'..=b'z' => Ok(c - b'a' + 26),
            b'0'..=b'9' => Ok(c - b'0' + 52),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => Err(()),
        }
    }
    if !s.len().is_multiple_of(4) {
        return Err(());
    }
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for chunk in bytes.chunks(4) {
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        let c = if chunk[2] == b'=' { 0 } else { val(chunk[2])? };
        let d = if chunk[3] == b'=' { 0 } else { val(chunk[3])? };
        out.push((a << 2) | (b >> 4));
        if chunk[2] != b'=' {
            out.push((b << 4) | (c >> 2));
        }
        if chunk[3] != b'=' {
            out.push((c << 6) | d);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_decode_basic() {
        assert_eq!(base64_decode("YWRtaW46c2VjcmV0").unwrap(), b"admin:secret");
        assert_eq!(base64_decode("").unwrap(), Vec::<u8>::new());
        assert!(base64_decode("????").is_err());
        assert!(base64_decode("YQ").is_err());
    }

    #[test]
    fn base64_decode_padding() {
        assert_eq!(base64_decode("YQ==").unwrap(), b"a");
        assert_eq!(base64_decode("YWI=").unwrap(), b"ab");
    }

    #[test]
    fn constant_eq_works() {
        assert!(constant_eq(b"abc", b"abc"));
        assert!(!constant_eq(b"abc", b"abd"));
        assert!(!constant_eq(b"abc", b"abcd"));
        assert!(!constant_eq(b"", b"a"));
        // 长度差为 256 的倍数时也不能因截断而误判相等。
        assert!(!constant_eq(b"", &[0u8; 256]));
        assert!(!constant_eq(&[0u8; 256], b""));
    }

    #[test]
    fn client_ip_prefers_forwarded_from_trusted_proxy() {
        let peer: SocketAddr = "127.0.0.1:50000".parse().unwrap();
        let mut h = HeaderMap::new();
        h.insert("x-forwarded-for", "1.2.3.4, 5.6.7.8".parse().unwrap());
        assert_eq!(client_ip(&h, peer), "1.2.3.4");
        h.insert("x-real-ip", "9.9.9.9".parse().unwrap());
        assert_eq!(client_ip(&h, peer), "1.2.3.4");

        // 私网对端同样视为可信代理。
        let peer: SocketAddr = "192.168.1.10:50000".parse().unwrap();
        assert_eq!(client_ip(&h, peer), "1.2.3.4");
    }

    #[test]
    fn client_ip_ignores_forwarded_from_public_peer() {
        let peer: SocketAddr = "203.0.113.7:50000".parse().unwrap();
        let mut h = HeaderMap::new();
        h.insert("x-forwarded-for", "1.2.3.4".parse().unwrap());
        h.insert("x-real-ip", "9.9.9.9".parse().unwrap());
        assert_eq!(client_ip(&h, peer), "203.0.113.7");
    }

    #[test]
    fn client_ip_falls_back_to_peer() {
        let peer: SocketAddr = "127.0.0.1:50000".parse().unwrap();
        assert_eq!(client_ip(&HeaderMap::new(), peer), "127.0.0.1");
    }

    #[tokio::test]
    async fn max_requests_queues_instead_of_rejecting() {
        use crate::balance::Balancer;
        use crate::config::Config;
        use crate::stats::Stats;

        let dir = tempfile::tempdir().unwrap();
        let stats_path = dir.path().join("data.yml");
        let stats = Arc::new(Stats::load(stats_path.to_str().unwrap()).unwrap());
        let config = Config {
            listen: "127.0.0.1:0".into(),
            auth: None,
            proxy: None,
            upstream: Vec::new(),
            scan_interval: None,
            max_requests: 1,
            fail_on_upstream_error: true,
        };
        let ctx = Arc::new(AppContext {
            config: Arc::new(config),
            clients: Vec::new(),
            stats,
            balancer: Arc::new(Balancer::new(&[])),
            locks: Arc::new(std::sync::Mutex::new(Default::default())),
            request_limit: Some(Arc::new(tokio::sync::Semaphore::new(1))),
            write_locks: Arc::new(tokio::sync::Mutex::new(Default::default())),
            spool_dir: dir.path().join("spool"),
        });
        // 测试上下文需要保证临时目录生命周期覆盖整个用例。
        let _keep = dir;
        let peer: SocketAddr = "127.0.0.1:40000".parse().unwrap();
        let make_request = || {
            Request::builder()
                .method(Method::OPTIONS)
                .uri("/dav/")
                .body(Body::empty())
                .unwrap()
        };

        let first = handler(State(ctx.clone()), ConnectInfo(peer), make_request()).await;
        assert_eq!(first.status(), StatusCode::OK);

        // 第一个响应体仍持有着许可，第二个请求应等待而不是立即 503。
        let ctx2 = ctx.clone();
        let second =
            tokio::spawn(
                async move { handler(State(ctx2), ConnectInfo(peer), make_request()).await },
            );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!second.is_finished());

        // 释放第一个响应（连同许可）后，排队的请求继续执行。
        drop(first);
        let resp = tokio::time::timeout(std::time::Duration::from_secs(1), second)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[test]
    fn basic_auth_check() {
        use crate::config::AuthConfig;
        let auth = AuthConfig {
            user: "admin".into(),
            pass: "secret".into(),
        };
        let mut h = HeaderMap::new();
        assert!(!check_basic_auth(&h, &auth));
        h.insert(
            header::AUTHORIZATION,
            "Basic YWRtaW46c2VjcmV0".parse().unwrap(),
        );
        assert!(check_basic_auth(&h, &auth));
        h.insert(
            header::AUTHORIZATION,
            "Basic YWRtaW46d3Jvbmc=".parse().unwrap(),
        );
        assert!(!check_basic_auth(&h, &auth));
    }
}
