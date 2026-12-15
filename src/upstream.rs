//! 上游 WebDAV HTTP 客户端。
//!
//! 契约见 `.pi-temp/rust-contract.md`。两个底层 `reqwest::Client`：
//! - `read_client`：GET/HEAD 跟随跨主机临时重定向（例如 OpenList 的 302 下载链接）；
//!   reqwest 在跨主机时自动剥离 `Authorization`，凭据不会泄漏到下载主机。
//! - `write_client`：`Policy::none()`，写操作与 PROPFIND 不跟随任何重定向，
//!   避免把失败的写入伪装成重定向后的 HTML 页面。
//!
//! 所有请求体/响应体均为流式，不在本地缓冲大文件。

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;

use axum::body::Body;
use axum::body::HttpBody;
use bytes::Bytes;
use futures_util::Stream;
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use reqwest::redirect::Policy;
use reqwest::{Client, Proxy};
use tokio::sync::Semaphore;
use url::Url;

use crate::config::UpstreamConfig;
use crate::upstream_id::UpstreamId;

/// 上游响应：状态码/响应头原样透传（过滤逐跳头），body 为流。
pub struct UpstreamResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Body,
}

/// 上游请求错误：网络层失败，或上游返回的状态码（原样映射给下游）。
#[derive(Debug, thiserror::Error)]
pub enum UpstreamError {
    #[error("upstream network error: {0}")]
    Network(#[from] reqwest::Error),
    #[error("upstream status: {0}")]
    Status(StatusCode),
}

/// 单个上游的 WebDAV 客户端。
pub struct UpstreamClient {
    id: UpstreamId,
    base: Url,
    read_client: Client,
    write_client: Client,
    user: String,
    pass: String,
    /// 单上游并发请求闸门；None 表示不限。
    concurrency: Option<Arc<Semaphore>>,
}

impl UpstreamClient {
    /// 创建客户端。`proxy` 为可选代理 URL（http/https/socks5）。
    pub fn new(cfg: &UpstreamConfig, proxy: Option<&str>) -> anyhow::Result<Self> {
        let id = cfg.id.clone();
        let mut base = Url::parse(&cfg.url)
            .map_err(|e| anyhow::anyhow!("invalid upstream url for id {id}: {e}"))?;
        match base.scheme() {
            "http" | "https" => {}
            other => {
                return Err(anyhow::anyhow!(
                    "unsupported upstream url scheme for id {id}: {other}"
                ));
            }
        }
        // 统一为带尾部斜杠的目录形式，便于 `join` 语义。
        if !base.path().ends_with('/') {
            let p = format!("{}/", base.path());
            base.set_path(&p);
        }
        base.set_query(None);
        base.set_fragment(None);

        // 读客户端限制从发起到响应头的等待时间；写客户端不设总时长上限，
        // 避免慢速但持续有进展的上传被固定 deadline 截断。连接阶段仍有超时。
        let mut read_builder = Client::builder()
            .redirect(Policy::limited(5))
            .no_proxy()
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_secs(120));
        let mut write_builder = Client::builder()
            .redirect(Policy::none())
            .no_proxy()
            .connect_timeout(Duration::from_secs(10));

        if let Some(p) = proxy.filter(|s| !s.is_empty()) {
            let proxy = Proxy::all(p)
                .map_err(|e| anyhow::anyhow!("invalid proxy url for upstream {id}: {e}"))?;
            read_builder = read_builder.proxy(proxy.clone());
            write_builder = write_builder.proxy(proxy);
        }

        let read_client = read_builder
            .build()
            .map_err(|e| anyhow::anyhow!("build read client for upstream {id}: {e}"))?;
        let write_client = write_builder
            .build()
            .map_err(|e| anyhow::anyhow!("build write client for upstream {id}: {e}"))?;

        // concurrency=0 表示不限，不构造信号量。
        let concurrency = (cfg.concurrency > 0).then(|| Arc::new(Semaphore::new(cfg.concurrency)));

        Ok(Self {
            id,
            base,
            read_client,
            write_client,
            user: cfg.user.clone(),
            pass: cfg.pass.clone(),
            concurrency,
        })
    }

    /// 获取单上游并发许可；不限时立即返回。许可随响应 body 持有到流结束。
    async fn acquire_owned(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        match &self.concurrency {
            Some(sem) => Some(sem.clone().acquire_owned().await.expect("semaphore closed")),
            None => None,
        }
    }

    /// 上游 id（便于调用方记录日志）。
    pub fn id(&self) -> &UpstreamId {
        &self.id
    }

    /// 解析后的基础 URL（不含 query/fragment），例如 `http://host:5243/dav/`。
    pub fn endpoint(&self) -> &Url {
        &self.base
    }

    /// PROPFIND：body 可为空；跟写操作一样不跟随重定向。
    pub async fn propfind(
        &self,
        path: &str,
        depth: &str,
    ) -> Result<UpstreamResponse, UpstreamError> {
        let req = self
            .write_client
            .request(
                Method::from_bytes(b"PROPFIND").unwrap(),
                self.build_url(path),
            )
            .header("Depth", sanitize_header_value(depth));
        let req = self.apply_auth(req);
        let permit = self.acquire_owned().await;
        let resp = req.send().await?;
        Ok(response_from(resp, permit))
    }

    /// 通用流式请求（PUT/DELETE/MKCOL/MOVE/COPY/PROPPATCH/LOCK/UNLOCK 等）。
    /// 写操作不跟随重定向。
    pub async fn request_stream(
        &self,
        method: Method,
        path: &str,
        headers: HeaderMap,
        body: Body,
    ) -> Result<UpstreamResponse, UpstreamError> {
        let mut filtered = filter_headers(&headers);
        // 流体的长度由调用方显式给出，避免重复来源冲突。
        if !filtered.contains_key(http::header::CONTENT_LENGTH)
            && let Some(len) = body.size_hint().exact()
            && let Ok(v) = HeaderValue::from_str(&len.to_string())
        {
            filtered.insert(http::header::CONTENT_LENGTH, v);
        }
        let req = self
            .write_client
            .request(method, self.build_url(path))
            .headers(filtered)
            .body(reqwest::Body::wrap_stream(BodyStream { inner: body }));
        let req = self.apply_auth(req);
        let permit = self.acquire_owned().await;
        let resp = req.send().await?;
        Ok(response_from(resp, permit))
    }

    /// GET：跟随重定向；body 为空，流式返回响应。
    pub async fn get_stream(
        &self,
        path: &str,
        headers: HeaderMap,
    ) -> Result<UpstreamResponse, UpstreamError> {
        let req = self
            .read_client
            .get(self.build_url(path))
            .headers(filter_headers(&headers));
        let req = self.apply_auth(req);
        let permit = self.acquire_owned().await;
        let resp = req.send().await?;
        Ok(response_from(resp, permit))
    }

    /// 用配置的 basic auth 覆盖入站 Authorization。
    fn apply_auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if self.user.is_empty() && self.pass.is_empty() {
            return req;
        }
        req.basic_auth(&self.user, Some(&self.pass))
    }

    /// cfg.url 为前缀，path 以 `/` 开头；segment 按需要 percent-encode（保留 `/`）。
    fn build_url(&self, path: &str) -> Url {
        let mut url = self.base.clone();
        let encoded = encode_path(path);
        if encoded.is_empty() || encoded == "/" {
            return url;
        }
        // 路径段逐个 join，避免 `..` 破坏基础前缀。
        let mut segments = Vec::new();
        for seg in encoded.trim_start_matches('/').split('/') {
            match seg {
                "" => continue,
                "." => continue,
                ".." => {
                    segments.pop();
                }
                other => segments.push(other),
            }
        }
        let tail = segments.join("/");
        if !tail.is_empty() {
            let new_path = format!("{}{}", url.path(), tail);
            url.set_path(&new_path);
        }
        url
    }
}

/// percent-encode 已解码的路径，保留 `/`。
///
/// **不能**保留字面 `%XX`：内部路径是解码后的文本，`a%20b.txt` 与 `a b.txt`
/// 必须编码成不同的 wire 路径（`%2520` / `%20`），否则会写到上游同一路径。
pub(crate) fn encode_path(path: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let bytes = path.as_bytes();
    let mut out = String::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'/' || b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
            i += 1;
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
            i += 1;
        }
    }
    out
}

/// Depth 等自定义头的值做 CR/LF 清洗，防止头注入。
fn sanitize_header_value(s: &str) -> HeaderValue {
    HeaderValue::from_str(s.trim()).unwrap_or_else(|_| HeaderValue::from_static(""))
}

/// 过滤逐跳头/Host/Authorization；Authorization 由客户端自身注入。
/// Connection 中列出的自定义头同样视为逐跳头。
fn filter_headers(input: &HeaderMap) -> HeaderMap {
    let mut tokens: Vec<String> = Vec::new();
    for v in input.get_all(http::header::CONNECTION).iter() {
        if let Ok(s) = v.to_str() {
            tokens.extend(
                s.split(',')
                    .map(|t| t.trim().to_ascii_lowercase())
                    .filter(|t| !t.is_empty()),
            );
        }
    }
    let mut out = HeaderMap::with_capacity(input.len());
    for (name, value) in input.iter() {
        if is_hop_by_hop(name)
            || name == http::header::HOST
            || name == http::header::AUTHORIZATION
            || tokens.iter().any(|t| t == name.as_str())
        {
            continue;
        }
        out.insert(name.clone(), value.clone());
    }
    out
}

/// RFC 7230 1.1 逐跳头集合（含 Connection 列出的自定义头）。
fn is_hop_by_hop(name: &http::HeaderName) -> bool {
    matches!(
        name.as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
    )
}

/// 把 reqwest 响应转成 axum `Body`，过滤逐跳响应头后流式返回。
/// `permit` 随响应 body 流持有，直到 body 被完全消费或丢弃才释放，
/// 使并发限制覆盖整个响应传输过程，而不仅是请求发起。
fn response_from(
    resp: reqwest::Response,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
) -> UpstreamResponse {
    let status = resp.status();
    let headers = filter_headers(resp.headers());
    let stream = resp.bytes_stream();
    let body = Body::from_stream(StreamAdapter {
        inner: Box::pin(stream),
        _permit: permit,
    });
    UpstreamResponse {
        status,
        headers,
        body,
    }
}

/// 把 reqwest 字节流适配成 `Stream<Item = Result<Bytes, std::io::Error>>`，
/// 供 `axum::body::Body::from_stream` 使用。
struct StreamAdapter {
    inner: Pin<Box<dyn Stream<Item = Result<Bytes, reqwest::Error>> + Send>>,
    _permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl Stream for StreamAdapter {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        match self.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(b))) => Poll::Ready(Some(Ok(b))),
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(std::io::Error::other(e)))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// 将 axum `Body` 适配成 reqwest 可消费的 `Stream<Item = Result<Bytes, E>>`。
struct BodyStream {
    inner: Body,
}

impl Stream for BodyStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        // `axum::body::Body` 实现 `Unpin`，可以直接 `get_mut` 取 `&mut Self`，不需要 unsafe。
        let this = self.get_mut();
        loop {
            match Pin::new(&mut this.inner).poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                    Ok(bytes) => return Poll::Ready(Some(Ok(bytes))),
                    // trailer 帧（非数据帧）不是结束信号：跳过并继续读后续帧，
                    // 否则会把带 trailer 的请求体凭空截断。
                    Err(_) => continue,
                },
                Poll::Ready(Some(Err(e))) => {
                    return Poll::Ready(Some(Err(std::io::Error::other(e))));
                }
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::body::to_bytes;
    use axum::extract::State;
    use axum::response::IntoResponse;
    use axum::routing::any;
    use std::sync::{Arc, Mutex};
    use tokio::net::TcpListener;

    type RequestLog = Arc<Mutex<Vec<(String, String, String, String)>>>;

    fn test_config(url: &str, user: &str, pass: &str) -> UpstreamConfig {
        UpstreamConfig {
            id: UpstreamId::new("1").unwrap(),
            url: url.to_string(),
            user: user.to_string(),
            pass: pass.to_string(),
            capacity: crate::config::Capacity::Ratio { weight: 1.0 },
            concurrency: 0,
        }
    }

    #[test]
    fn concurrency_zero_is_unlimited_nonzero_builds_semaphore() {
        let cfg = test_config("http://example.com/dav/", "", "");
        let client = UpstreamClient::new(&cfg, None).unwrap();
        assert!(client.concurrency.is_none());

        let mut cfg = test_config("http://example.com/dav/", "", "");
        cfg.concurrency = 3;
        let client = UpstreamClient::new(&cfg, None).unwrap();
        let sem = client.concurrency.as_ref().unwrap();
        assert_eq!(sem.available_permits(), 3);
    }

    async fn spawn_server(log: RequestLog) -> String {
        let app = Router::new()
            .route("/", any(handler))
            .route("/{*path}", any(handler))
            .with_state(log);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    async fn handler(
        State(log): State<RequestLog>,
        req: axum::extract::Request,
    ) -> impl IntoResponse {
        let method = req.method().to_string();
        let uri = req.uri().to_string();
        let authorization = req
            .headers()
            .get(http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let custom = req
            .headers()
            .get("x-test-header")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        log.lock()
            .unwrap()
            .push((method.clone(), uri.clone(), authorization, custom));

        // 所有方法都返回 302：GET/HEAD 应跟随，写操作/PROPFIND 不应跟随。
        if uri.starts_with("/redirect") {
            return (
                StatusCode::FOUND,
                [(http::header::LOCATION, "/target")],
                "redirecting",
            )
                .into_response();
        }
        let body = format!("{method} {uri}");
        (StatusCode::OK, body).into_response()
    }

    #[test]
    fn url_encoding_preserves_slashes_and_escapes_literal_percent() {
        let cfg = test_config("http://example.com/dav/", "", "");
        let client = UpstreamClient::new(&cfg, None).unwrap();
        assert_eq!(
            client.build_url("/a b/c%20d/中文.txt").as_str(),
            "http://example.com/dav/a%20b/c%2520d/%E4%B8%AD%E6%96%87.txt"
        );
        assert_eq!(
            client.build_url("/x/../y").as_str(),
            "http://example.com/dav/y"
        );
    }

    #[tokio::test]
    async fn forwards_headers_and_basic_auth() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let base = spawn_server(log.clone()).await;
        let cfg = test_config(&format!("{base}/dav/"), "admin", "secret");
        let client = UpstreamClient::new(&cfg, None).unwrap();

        let mut headers = HeaderMap::new();
        headers.insert("x-test-header", HeaderValue::from_static("v"));
        headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_static("Bearer forged"),
        );
        headers.insert(http::header::HOST, HeaderValue::from_static("evil.example"));
        headers.insert(
            http::header::CONNECTION,
            HeaderValue::from_static("x-test-header"),
        );
        client.get_stream("/file.txt", headers).await.unwrap();

        let records = log.lock().unwrap().clone();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].1, "/dav/file.txt");
        assert_eq!(records[0].2, "Basic YWRtaW46c2VjcmV0");
        assert_eq!(records[0].3, "");
    }

    #[tokio::test]
    async fn get_follows_redirect_but_write_does_not() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let base = spawn_server(log.clone()).await;
        let cfg = test_config(&base, "", "");
        let client = UpstreamClient::new(&cfg, None).unwrap();

        let resp = client
            .get_stream("/redirect", HeaderMap::new())
            .await
            .unwrap();
        assert_eq!(resp.status, StatusCode::OK);
        let body = to_bytes(resp.body, 1024).await.unwrap();
        assert_eq!(body.as_ref(), b"GET /target");

        let resp = client
            .request_stream(
                Method::PUT,
                "/redirect",
                HeaderMap::new(),
                Body::from("payload"),
            )
            .await
            .unwrap();
        assert_eq!(resp.status, StatusCode::FOUND);

        let resp = client.propfind("/redirect", "1").await.unwrap();
        assert_eq!(resp.status, StatusCode::FOUND);

        let records = log.lock().unwrap().clone();
        assert_eq!(records.len(), 4);
        assert_eq!(records[0].0, "GET");
        assert_eq!(records[1].0, "GET");
        assert_eq!(records[2].0, "PUT");
        assert_eq!(records[3].0, "PROPFIND");
    }
    #[test]
    fn build_url_distinguishes_literal_percent_from_decoded_space() {
        let cfg = test_config("http://example.com/dav/", "", "");
        let client = UpstreamClient::new(&cfg, None).unwrap();
        assert_ne!(
            client.build_url("/a b.txt").as_str(),
            client.build_url("/a%20b.txt").as_str()
        );
        assert_eq!(
            client.build_url("/a%20b.txt").as_str(),
            "http://example.com/dav/a%2520b.txt"
        );
    }
}
