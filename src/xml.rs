//! WebDAV XML：PROPFIND 请求解析、multistatus 解析与生成。
//!
//! 输出与 Go 版 `src/server/xml.go` 同构：`/dav` 前缀、URL 转义 href、
//! `D:multistatus xmlns:D="DAV:"`、200 propstat 内嵌标准 DAV live properties。

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use quick_xml::Reader;
use quick_xml::events::Event;

use crate::upstream_id::UpstreamId;

/// 单条 WebDAV 条目。
///
/// `storage_id` 记录条目来源上游，用于 winner 合并（同 mtime 时字典序小者优先）；
/// `None` 表示未绑定上游的虚拟条目（解析期尚未由发现层填充）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DavEntry {
    pub storage_id: Option<UpstreamId>,
    pub path: String,
    pub href: String,
    pub is_dir: bool,
    pub size: i64,
    pub mtime: Option<DateTime<Utc>>,
    pub etag: Option<String>,
    pub content_type: Option<String>,
}

/// 规范化 ETag：保留弱标签的 `W/` 前缀，统一用双引号包裹 opaque-tag。
/// 上游可能返回裸值（不规范实现），这里一并兼容；空值返回 None。
pub fn normalize_etag(raw: &str) -> Option<String> {
    let value = raw.trim();
    if value.is_empty() {
        return None;
    }
    let (weak, rest) = match value.strip_prefix("W/") {
        Some(rest) => (true, rest),
        None => (false, value),
    };
    let opaque = rest.trim().trim_matches('"');
    if opaque.is_empty() {
        return None;
    }
    Some(format!("{}\"{}\"", if weak { "W/" } else { "" }, opaque))
}

/// 条目的有效 ETag：上游值优先，否则用确定性哈希回退（跨重启稳定）。
/// 回退值总是强 ETag，与 PROPFIND/GET/HEAD 输出保持一致。
pub fn effective_etag(entry: &DavEntry) -> String {
    entry.etag.clone().unwrap_or_else(|| {
        let mtime_nanos = entry
            .mtime
            .and_then(|t| t.timestamp_nanos_opt())
            .unwrap_or(0);
        format!(
            "\"{:016x}-{:x}-{:x}\"",
            fnv1a(entry.path.as_bytes()),
            mtime_nanos,
            entry.size
        )
    })
}

/// 解析后的 PROPFIND 请求。空 body 视为 `allprop`。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PropfindRequest {
    pub allprop: bool,
    pub propnames: Vec<String>,
    pub propname: bool,
}

/// PROPPATCH 的单个属性操作。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PropPatchOp {
    pub name: String,
    /// None 表示 remove；Some 为 set 的文本值。
    pub value: Option<String>,
}

/// 解析 PROPPATCH 的 set/remove 操作。仅支持纯文本/简单 XML 值。
///
/// 属性名按 Clark 记法保留命名空间（含默认命名空间与嵌套声明）；值中的字符
/// 引用会解码，litmus 的 `prophighunicode` 依赖 `&#65536;` 还原成 U+10000。
pub fn parse_proppatch(body: &[u8]) -> Result<Vec<PropPatchOp>, String> {
    let mut reader = Reader::from_reader(body);
    reader.config_mut().trim_text(false);
    reader.config_mut().allow_dangling_amp = true;
    let mut ops = Vec::new();
    let mut root_seen = false;
    let mut mode: Option<bool> = None; // Some(true)=set, Some(false)=remove
    let mut in_prop = false;
    let mut current: Option<(String, String)> = None;
    // 属性元素在栈中的深度：只有它自己的 End 才结束取值（值内的嵌套元素不算）。
    let mut value_depth: Option<usize> = None;
    let mut stack: Vec<String> = Vec::new();
    let mut scopes: Vec<HashMap<String, String>> = Vec::new();
    loop {
        let event = reader
            .read_event()
            .map_err(|e| format!("invalid PROPPATCH XML: {e}"))?;
        let empty = matches!(&event, Event::Empty(_));
        match event {
            Event::Start(e) | Event::Empty(e) => {
                let name = loc_str(e.name().as_ref());
                if !root_seen {
                    if name != "propertyupdate" {
                        return Err(format!("unexpected root element <{name}>"));
                    }
                    root_seen = true;
                    scopes.push(ns_decls(&e)?);
                    if empty {
                        scopes.pop();
                    }
                    continue;
                }
                scopes.push(ns_decls(&e)?);
                let mut started = false;
                match name.as_str() {
                    "set" => mode = Some(true),
                    "remove" => mode = Some(false),
                    "prop" => in_prop = true,
                    _ if in_prop && current.is_none() => {
                        current = Some((
                            resolve_prop_name(e.name().as_ref(), &scopes)?,
                            String::new(),
                        ));
                        started = true;
                    }
                    _ => {}
                }
                if !empty {
                    stack.push(name);
                    if started {
                        value_depth = Some(stack.len());
                    }
                } else {
                    // <custom/>：set 写入空字符串；remove 记录删除。
                    if started && let (Some(set), Some((n, v))) = (mode, current.take()) {
                        ops.push(PropPatchOp {
                            name: n,
                            value: set.then_some(v),
                        });
                    }
                    scopes.pop();
                }
            }
            Event::Text(e) => {
                if let Some((_, value)) = current.as_mut() {
                    value.push_str(&String::from_utf8_lossy(e.as_ref()));
                }
            }
            // quick-xml 把字符/实体引用拆成独立事件（`&#65536;` 不是 Text）。
            Event::GeneralRef(r) => {
                if let Some((_, value)) = current.as_mut() {
                    append_ref(value, &r)?;
                }
            }
            Event::CData(e) => {
                if let Some((_, value)) = current.as_mut() {
                    value.push_str(&String::from_utf8_lossy(e.as_ref()));
                }
            }
            Event::End(e) => {
                scopes.pop();
                let name = loc_str(e.name().as_ref());
                if name == "prop" {
                    in_prop = false;
                }
                if value_depth == Some(stack.len())
                    && let (Some(set), Some((n, v))) = (mode, current.take())
                {
                    ops.push(PropPatchOp {
                        name: n,
                        value: set.then_some(v.trim().to_string()),
                    });
                    value_depth = None;
                }
                stack.pop();
            }
            Event::Eof => break,
            _ => {}
        }
    }
    if !root_seen {
        return Err("missing <propertyupdate> root element".to_string());
    }
    Ok(ops)
}

/// 一条对客户端可见的锁（由 dav 层从内存锁表投影而来）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LockInfo {
    pub token: String,
    pub exclusive: bool,
    pub depth_zero: bool,
    pub owner: Option<String>,
    pub timeout_secs: u64,
}

/// 锁视图：按聚合路径预计算“对该条目生效”的锁（含祖先 infinity 锁）。
#[derive(Clone, Debug, Default)]
pub struct LockView {
    pub by_path: HashMap<String, Vec<LockInfo>>,
    /// 聚合路径 -> dead properties（PROPPATCH 写入，按路径精确匹配）。
    pub dead: HashMap<String, Vec<(String, String)>>,
}

/// 取本地名（去掉命名空间前缀）。
fn local(name: &[u8]) -> &[u8] {
    match name.iter().position(|b| *b == b':') {
        Some(i) => &name[i + 1..],
        None => name,
    }
}

fn loc_str(name: &[u8]) -> String {
    String::from_utf8_lossy(local(name)).into_owned()
}

/// DAV 命名空间 URI。
pub(crate) const DAV_NAMESPACE: &str = "DAV:";

/// 属性名的 Clark 记法拆解：`{namespace-uri}local-name`。
///
/// 没有 `{ns}` 前缀的旧格式（历史上按本地名保存）按 DAV 命名空间处理，
/// 兼容 `data.yml` 里升级前的 dead properties 与只传本地名的调用方。
pub(crate) fn prop_key_parts(key: &str) -> (&str, &str) {
    if let Some(rest) = key.strip_prefix('{')
        && let Some(end) = rest.find('}')
    {
        return (&rest[..end], &rest[end + 1..]);
    }
    (DAV_NAMESPACE, key.rsplit(':').next().unwrap_or(key))
}

/// DAV 命名空间的属性 key。
fn dav_key(name: &str) -> String {
    format!("{{{DAV_NAMESPACE}}}{name}")
}

/// 解析一个元素上的 `xmlns` 声明，返回前缀（默认命名空间为空串）到 URI 的映射。
///
/// `xmlns:p=""` 是非法声明（XML Namespaces 1.0 不允许取消前缀绑定），必须报错：
/// litmus 的 `propfind_invalid2` 依赖该请求被拒绝。
fn ns_decls(e: &quick_xml::events::BytesStart<'_>) -> Result<HashMap<String, String>, String> {
    let mut decls = HashMap::new();
    for attr in e.attributes() {
        let attr = attr.map_err(|e| format!("invalid XML attribute: {e}"))?;
        let raw = attr.key.as_ref();
        let prefix = if raw == b"xmlns" {
            String::new()
        } else if let Some(p) = raw.strip_prefix(b"xmlns:") {
            String::from_utf8_lossy(p).into_owned()
        } else {
            continue;
        };
        let value = attr
            .unescape_value()
            .map_err(|e| format!("invalid xmlns declaration: {e}"))?
            .into_owned();
        if !prefix.is_empty() && value.is_empty() {
            return Err(format!(
                "invalid empty namespace declaration for prefix `{prefix}`"
            ));
        }
        decls.insert(prefix, value);
    }
    Ok(decls)
}

/// 在命名空间作用域栈中由内向外查找前缀绑定；空前缀查默认命名空间。
fn lookup_ns<'a>(scopes: &'a [HashMap<String, String>], prefix: &str) -> Option<&'a str> {
    scopes
        .iter()
        .rev()
        .find_map(|scope| scope.get(prefix).map(String::as_str))
}

/// 把请求里的属性元素名解析成属性 key（Clark 记法）。
///
/// DAV 命名空间返回裸本地名（与 live 属性、只传本地名的旧调用方兼容）；显式
/// `xmlns=""` 返回 `{}local-name`；其它命名空间返回 `{ns}local-name`。
fn resolve_prop_name(name: &[u8], scopes: &[HashMap<String, String>]) -> Result<String, String> {
    let (prefix, local) = match name.iter().position(|b| *b == b':') {
        Some(i) => (
            Some(String::from_utf8_lossy(&name[..i]).into_owned()),
            &name[i + 1..],
        ),
        None => (None, name),
    };
    let local = String::from_utf8_lossy(local).into_owned();
    if local.is_empty() {
        return Err("empty property name".to_string());
    }
    let ns = match prefix {
        Some(prefix) => lookup_ns(scopes, &prefix)
            .ok_or_else(|| format!("unbound namespace prefix `{prefix}`"))?,
        // 未声明默认命名空间时按 DAV 处理，兼容不带 xmlns 的宽松客户端。
        None => lookup_ns(scopes, "").unwrap_or(DAV_NAMESPACE),
    };
    Ok(match ns {
        DAV_NAMESPACE => local,
        "" => format!("{{}}{local}"),
        ns => format!("{{{ns}}}{local}"),
    })
}

/// 解析 `<D:propfind>`。空 body 视为 allprop；根元素错误或文件未闭合返回 Err。
pub fn parse_propfind(body: &[u8]) -> Result<PropfindRequest, String> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(PropfindRequest {
            allprop: true,
            ..Default::default()
        });
    }
    let mut reader = Reader::from_reader(body);
    reader.config_mut().trim_text(true);
    // 客户端可能发来未转义的裸 `&`：放宽为文本，避免整个请求直接 500（根元素校验不变）。
    reader.config_mut().allow_dangling_amp = true;
    let mut req = PropfindRequest::default();
    let mut root_seen = false;
    let mut root_closed = false;
    // 栈中 (本地名, 是否为 <prop> 容器)。仅 <prop> 的直接子元素计入 propnames。
    let mut stack: Vec<(String, bool)> = Vec::new();
    // 命名空间作用域栈：进 Start 压入该元素的 xmlns 声明，出 End 弹出。
    let mut scopes: Vec<HashMap<String, String>> = Vec::new();

    loop {
        let event = reader
            .read_event()
            .map_err(|e| format!("invalid PROPFIND XML: {e}"))?;
        let empty = matches!(&event, Event::Empty(_));
        match event {
            Event::Start(e) | Event::Empty(e) => {
                let name = loc_str(e.name().as_ref());
                if !root_seen {
                    if name != "propfind" {
                        return Err(format!("unexpected root element <{name}>"));
                    }
                    root_seen = true;
                    scopes.push(ns_decls(&e)?);
                    if empty {
                        scopes.pop();
                        root_closed = true;
                    }
                    continue;
                }
                if root_closed {
                    continue;
                }
                scopes.push(ns_decls(&e)?);
                let is_direct_prop_child = stack.len() == 1 && stack[0].1;
                if stack.is_empty() {
                    match name.as_str() {
                        "allprop" => req.allprop = true,
                        "propname" => req.propname = true,
                        "prop" | "include" if !empty => stack.push((name.clone(), name == "prop")),
                        _ => {}
                    }
                } else {
                    if is_direct_prop_child {
                        req.propnames
                            .push(resolve_prop_name(e.name().as_ref(), &scopes)?);
                    }
                    if !empty {
                        stack.push((name, false));
                    }
                }
                if empty {
                    scopes.pop();
                }
            }
            Event::End(e) => {
                scopes.pop();
                let name = loc_str(e.name().as_ref());
                if stack.is_empty() {
                    if root_seen && name == "propfind" {
                        root_closed = true;
                    }
                } else if stack.last().map(|(n, _)| n.as_str()) == Some(name.as_str()) {
                    stack.pop();
                }
            }
            Event::Eof => break,
            _ => {}
        }
    }
    if !root_closed {
        return Err("malformed PROPFIND XML: missing </propfind>".to_string());
    }
    Ok(req)
}

/// 最小百分号解码：处理 `%XX`，非法序列原样保留。
///
/// 整串解码的旧入口，保留给上层（`dav/methods.rs` 已改用 `normalize_href_path`；
/// 路径场景请用 `percent_decode_segment`，它会保留 `%2F`）。
#[allow(dead_code)]
pub(crate) fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(h), Some(l)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((h << 4) | l);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// 单段百分号解码：非法序列原样保留，且**保留 `%2F`/`%2f`**。
///
/// 保留 `%2F` 是为了避免「编码后的 `/`」在解码后被当成路径分隔符，注入出新的
/// 目录层级（路径穿越）。
pub(crate) fn percent_decode_segment(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(h), Some(l)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            // `%2F`/`%2f`：h == 2 且低位半字节为 0xF。保留时不消费这 3 个字节，
            // 由下面的逐字节复制原样输出。
            let encodes_slash = h == 0x2 && l == 0xF;
            if !encodes_slash {
                out.push((h << 4) | l);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    // 非法 UTF-8 字节（如 %FC）不能用 lossy 替换成 U+FFFD 篡改文件名；
    // 解码失败时原样返回输入，保留百分号编码。
    match String::from_utf8(out) {
        Ok(decoded) => decoded,
        Err(_) => s.to_string(),
    }
}

/// 对**已解码**的内部路径做分段折叠（不再次百分号解码）。
///
/// 内部路径里的 `%` 是字面字符，二次解码会把文件名里的 `%20` 变成空格。
fn normalize_decoded_path(p: &str) -> String {
    // 输入已是解码后的内部路径，`?`/`#` 是文件名的一部分，不能再按查询串截断。
    let mut parts: Vec<&str> = Vec::new();
    for part in p.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            s => parts.push(s),
        }
    }
    if parts.is_empty() {
        "/".into()
    } else {
        format!("/{}", parts.join("/"))
    }
}

/// 对（可能）百分号编码的路径做分段解码后折叠。
fn normalize_encoded_path(p: &str) -> String {
    let raw = p.split(['?', '#']).next().unwrap_or(p);
    let mut parts: Vec<String> = Vec::new();
    for part in raw.split('/') {
        let seg = percent_decode_segment(part);
        match seg.as_str() {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            _ => parts.push(seg),
        }
    }
    if parts.is_empty() {
        "/".into()
    } else {
        format!("/{}", parts.join("/"))
    }
}

/// 路径规范化：绝对 URL 取 path、去 query/fragment、**按段**百分号解码、按段清理。
///
/// 输入是 URI/href（可能含 `%XX`）；按 `/` 切段后才解码，避免 `%2F` 被当成
/// 路径分隔符注入额外层级。`%2F` 保留原样，交由上游 URL 构造阶段处理；
/// 解码后得到的 `..` 仍会被折叠。
pub(crate) fn normalize_href_path(href: &str) -> String {
    let raw = href.trim();
    let raw = if let Some(idx) = raw.find("://") {
        let rest = &raw[idx + 3..];
        match rest.find('/') {
            Some(i) => &rest[i..],
            None => "/",
        }
    } else {
        raw
    };
    normalize_encoded_path(raw)
}

/// 将 href 转为聚合路径：base（上游 endpoint 路径）按段边界剥离。
fn href_to_path(href: &str, base: &str) -> String {
    let mut p = normalize_href_path(href);
    let base_norm = normalize_href_path(base);
    // 先剥离调用方给出的上游 endpoint 前缀；再兼容上游直接把聚合前缀 `/dav` 写进 href 的情况。
    for prefix in [base_norm.as_str(), "/dav"] {
        if (prefix == "/" || p == prefix || !p.starts_with(&format!("{prefix}/"))) && p != prefix {
            continue;
        }
        p = if p == prefix {
            "/".to_string()
        } else {
            p[prefix.len()..].to_string()
        };
        if p.is_empty() {
            p = "/".to_string();
        }
        break;
    }
    p
}

/// 解析 `getlastmodified`：RFC1123 与常见 ISO/RFC3339 变体。
fn parse_time(s: &str) -> Option<DateTime<Utc>> {
    let s = s.trim().trim_matches('"');
    if s.is_empty() {
        return None;
    }
    for fmt in [
        "%a, %d %b %Y %H:%M:%S GMT",
        "%A, %d-%b-%y %H:%M:%S GMT",
        "%a %b %e %H:%M:%S %Y",
        "%Y-%m-%dT%H:%M:%S%.fZ",
        "%Y-%m-%dT%H:%M:%S%:z",
        "%Y-%m-%dT%H:%M:%S%.f%:z",
        "%Y-%m-%d %H:%M:%S%:z",
        "%Y-%m-%d %H:%M:%S UTC",
        "%Y-%m-%d %H:%M:%S",
    ] {
        if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(s, fmt) {
            return Some(dt.and_utc());
        }
        if let Ok(dt) = chrono::DateTime::parse_from_str(s, fmt) {
            return Some(dt.with_timezone(&Utc));
        }
    }
    chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
        .ok()
        .and_then(|d| d.and_hms_opt(0, 0, 0))
        .map(|dt| dt.and_utc())
}

#[derive(Default)]
struct PropStat {
    status: String,
    is_dir: bool,
    size: Option<i64>,
    mtime: Option<DateTime<Utc>>,
    etag: Option<String>,
    content_type: Option<String>,
}

#[derive(Default)]
struct RespBuilder {
    href: String,
    propstats: Vec<PropStat>,
    field: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Field {
    Href,
    Status,
    ContentLength,
    LastModified,
    ETag,
    ContentType,
}

fn field_from(name: &[u8]) -> Option<Field> {
    match name {
        b"href" => Some(Field::Href),
        b"status" => Some(Field::Status),
        b"getcontentlength" => Some(Field::ContentLength),
        b"getlastmodified" => Some(Field::LastModified),
        b"getetag" => Some(Field::ETag),
        b"getcontenttype" => Some(Field::ContentType),
        _ => None,
    }
}

/// 判断 propstat 状态行是否为成功（严格匹配 200，避免 `2000`/`OK` 等误导）。
///
/// `contains("200")` 会把 `HTTP/1.1 2000 OK` 误判为成功，这里按 token 精确解析。
fn status_is_ok(s: &str) -> bool {
    // 只认状态行中的状态码位置：`HTTP/1.1 200 OK` 或裸 `200 OK`。
    // 不能扫描任意 token，否则 reason phrase 里出现 "200" 会被误判成功。
    let mut tokens = s.split_whitespace();
    let first = tokens.next().unwrap_or("");
    if first.starts_with("HTTP/") {
        tokens.next() == Some("200")
    } else {
        first == "200"
    }
}

impl RespBuilder {
    fn finish(self, base: &str, storage_id: Option<UpstreamId>) -> Option<DavEntry> {
        if self.href.trim().is_empty() {
            return None;
        }
        let raw_href = self.href.trim().to_string();
        let mut is_dir = false;
        let mut size = 0i64;
        let mut mtime = None;
        let mut etag = None;
        let mut content_type = None;
        let mut ok = false;
        for ps in self.propstats {
            if !status_is_ok(&ps.status) {
                continue;
            }
            ok = true;
            is_dir |= ps.is_dir;
            if let Some(s) = ps.size {
                size = s;
            }
            if ps.mtime.is_some() {
                mtime = ps.mtime;
            }
            if ps.etag.is_some() {
                etag = ps.etag;
            }
            if ps.content_type.is_some() {
                content_type = ps.content_type;
            }
        }
        if !ok {
            return None;
        }
        let href = normalize_href_path(&raw_href);
        let path = href_to_path(&raw_href, base);
        Some(DavEntry {
            storage_id,
            path,
            href,
            is_dir,
            size: if is_dir { 0 } else { size },
            mtime,
            etag: etag.and_then(|v| normalize_etag(&v)),
            content_type,
        })
    }
}

/// 追加一条实体/字符引用：数字字符引用 + 5 个预定义实体。
///
/// 未知实体原样保留 `&name;`：上游可能依赖自定义实体，直接丢弃会静默篡改文件名。
fn append_ref(out: &mut String, r: &quick_xml::events::BytesRef<'_>) -> Result<(), String> {
    match r.resolve_char_ref() {
        Ok(Some(ch)) => {
            out.push(ch);
            return Ok(());
        }
        Ok(None) => {}
        Err(e) => return Err(format!("invalid character reference: {e}")),
    }
    let name = r
        .decode()
        .map_err(|e| format!("invalid entity reference: {e}"))?;
    match &*name {
        "amp" => out.push('&'),
        "lt" => out.push('<'),
        "gt" => out.push('>'),
        "quot" => out.push('"'),
        "apos" => out.push('\''),
        other => {
            out.push('&');
            out.push_str(other);
            out.push(';');
        }
    }
    Ok(())
}

/// 解析 `<D:multistatus>`，提取 status 200 的 propstat 属性。
/// `base` 为上游 endpoint 路径（如 `/dav/`）。
pub fn parse_multistatus(body: &[u8], base: &str) -> Result<Vec<DavEntry>, String> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(Vec::new());
    }
    let mut reader = Reader::from_reader(body);
    // 不按块 trim：否则 `Tom & Jerry` 会被切成两块并各自去掉空格（`TomJerry`）。
    // 字段值统一在 `End` 处整体 trim。
    reader.config_mut().trim_text(false);
    // 裸 `&`（客户端/上游未转义）按文本处理，不让整条响应解析失败。
    reader.config_mut().allow_dangling_amp = true;
    let mut entries = Vec::new();
    let mut current: Option<RespBuilder> = None;
    let mut root_seen = false;
    let mut text = String::new();

    loop {
        let event = reader
            .read_event()
            .map_err(|e| format!("invalid multistatus XML: {e}"))?;
        match event {
            Event::Start(e) | Event::Empty(e) => {
                let name = local(e.name().as_ref()).to_vec();
                match name.as_slice() {
                    b"multistatus" if !root_seen => root_seen = true,
                    b"response" => current = Some(RespBuilder::default()),
                    b"propstat" => {
                        if let Some(c) = current.as_mut() {
                            c.propstats.push(PropStat::default());
                        }
                    }
                    b"collection" => {
                        if let Some(c) = current.as_mut()
                            && let Some(ps) = c.propstats.last_mut()
                        {
                            ps.is_dir = true;
                        }
                    }
                    _ => {
                        if let Some(f) = field_from(&name)
                            && let Some(c) = current.as_mut()
                        {
                            text.clear();
                            c.field = Some(match f {
                                Field::Href => "href".to_string(),
                                Field::Status => "status".to_string(),
                                Field::ContentLength => "getcontentlength".to_string(),
                                Field::LastModified => "getlastmodified".to_string(),
                                Field::ETag => "getetag".to_string(),
                                Field::ContentType => "getcontenttype".to_string(),
                            });
                        }
                    }
                }
            }
            Event::Text(e) => {
                if current.as_ref().and_then(|c| c.field.as_deref()).is_some() {
                    let chunk = e
                        .xml10_content()
                        .map_err(|e| format!("invalid XML text: {e}"))?;
                    // 不逐块 trim：块边界处的空格属于值本身。
                    text.push_str(&chunk);
                }
            }
            Event::CData(e) => {
                if current.as_ref().and_then(|c| c.field.as_deref()).is_some() {
                    let chunk = e
                        .xml10_content()
                        .map_err(|e| format!("invalid CDATA content: {e}"))?;
                    text.push_str(&chunk);
                }
            }
            Event::GeneralRef(e) => {
                if current.as_ref().and_then(|c| c.field.as_deref()).is_some() {
                    append_ref(&mut text, &e)?;
                }
            }
            Event::End(e) => {
                let name = local(e.name().as_ref()).to_vec();
                if let Some(c) = current.as_mut()
                    && let Some(field) = c.field.take()
                {
                    // 字段结束处统一 trim（含换行/缩进的 href 也能正确解析）。
                    let value = text.trim().to_string();
                    // 同一 response 里可能出现多个 href，只取第一个，避免拼接出幻影路径。
                    if field == "href" && c.href.is_empty() {
                        c.href = value;
                    } else if let Some(ps) = c.propstats.last_mut() {
                        match field.as_str() {
                            "status" => ps.status = value,
                            "getcontentlength" => ps.size = value.parse().ok(),
                            "getlastmodified" => ps.mtime = parse_time(&value),
                            "getetag" => ps.etag = Some(value),
                            "getcontenttype" => ps.content_type = Some(value),
                            _ => {}
                        }
                    }
                    text.clear();
                }
                if name == b"response"
                    && let Some(c) = current.take()
                    && let Some(entry) = c.finish(base, None)
                {
                    entries.push(entry);
                }
                if name == b"multistatus" {
                    break;
                }
            }
            Event::Eof => break,
            _ => {}
        }
    }
    if !root_seen {
        return Err("missing <multistatus> root element".to_string());
    }
    // 聚合器上传/原子替换用的隐藏临时名不进入聚合视图，扫描也不会把它计入统计。
    entries.retain(|e| {
        !e.path
            .rsplit('/')
            .next()
            .is_some_and(|name| name.starts_with(".wda-tmp-"))
    });
    Ok(entries)
}

/// XML 文本转义（与 Go `xml.EscapeText` 对齐）。
fn escape_xml(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            _ => out.push(ch),
        }
    }
    out
}

/// 十六进制大写表：`percent_encode` 用它拼 `%XX`，避免每个字节一次 `format!` 分配。
const HEX: &[u8; 16] = b"0123456789ABCDEF";

/// 按段百分号编码 href 路径（保留 unreserved/sub-delims）。
fn percent_encode(s: &str) -> String {
    // 最坏情况（全字节都需编码）为 3 倍长度；按 1.25 倍预留，常见路径一次扩容即可。
    let mut out = String::with_capacity(s.len() + s.len() / 4);
    for b in s.bytes() {
        match b {
            b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'~'
            | b'!'
            | b'$'
            | b'&'
            | b'\''
            | b'('
            | b')'
            | b'*'
            | b'+'
            | b','
            | b';'
            | b'='
            | b':'
            | b'@' => out.push(b as char),
            _ => {
                out.push('%');
                out.push(HEX[(b >> 4) as usize] as char);
                out.push(HEX[(b & 0x0F) as usize] as char);
            }
        }
    }
    out
}

/// 生成 href：`/dav` + 聚合路径，目录补尾部 `/`，路径按段 URL 转义。
///
/// `dav_path` 是内部已解码路径，故折叠时用 `normalize_decoded_path`：文件名里的
/// 字面 `%20` 会被编码成 `%2520`，而不是被二次解码成空格。
pub(crate) fn format_href(dav_path: &str, is_dir: bool) -> String {
    let clean = normalize_decoded_path(dav_path);
    let mut full = if clean == "/" {
        "/dav/".to_string()
    } else {
        format!("/dav{}", clean)
    };
    if is_dir && !full.ends_with('/') {
        full.push('/');
    }
    full.split('/')
        .map(percent_encode)
        .collect::<Vec<_>>()
        .join("/")
}

fn iso_time(t: &DateTime<Utc>) -> String {
    t.format("%a, %d %b %Y %H:%M:%S GMT").to_string()
}

/// 64 位 FNV-1a：etag 回退值用，跨进程重启稳定（`DefaultHasher` 不是）。
fn fnv1a(bytes: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for b in bytes {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

const ALL_PROPS: &[&str] = &[
    "displayname",
    "resourcetype",
    "getlastmodified",
    "quota-available-bytes",
    "quota-used-bytes",
    "getcontentlength",
    "getcontenttype",
    "getetag",
    "lockdiscovery",
    "supportedlock",
];

/// 请求是否要这个 DAV live 属性；命名空间非 DAV 的同名属性不算（那是 dead property）。
fn wants(req: &PropfindRequest, name: &str) -> bool {
    if req.propname {
        return ALL_PROPS.contains(&name);
    }
    if req.allprop {
        return true;
    }
    req.propnames.iter().any(|n| {
        let (ns, local) = prop_key_parts(n);
        local == name && ns == DAV_NAMESPACE
    })
}

/// 响应内命名空间前缀表：其它命名空间按首次出现顺序分配 `P`、`P2`、`P3`…
///
/// 同一响应里同一 URI 复用同一个前缀，避免每个属性各写一个前缀。
#[derive(Default)]
struct NsRegistry {
    assigned: HashMap<String, String>,
}

impl NsRegistry {
    fn prefix(&mut self, ns: &str) -> String {
        if let Some(prefix) = self.assigned.get(ns) {
            return prefix.clone();
        }
        let prefix = if self.assigned.is_empty() {
            "P".to_string()
        } else {
            format!("P{}", self.assigned.len() + 1)
        };
        self.assigned.insert(ns.to_string(), prefix.clone());
        prefix
    }
}

/// 渲染一个属性元素（dead property 与缺失属性共用）。
///
/// DAV 命名空间输出 `<D:local>`；无命名空间输出 `<local xmlns="">`，避免被外层
/// 默认命名空间吞掉；其它命名空间用 `NsRegistry` 分配的独立前缀。
/// `value` 为 None 时输出自闭合元素（propname 请求与 404 propstat 用）。
fn write_prop_element(
    out: &mut String,
    indent: &str,
    ns: &str,
    local: &str,
    value: Option<&str>,
    self_close_space: bool,
    reg: &mut NsRegistry,
) {
    let close = if self_close_space { " />" } else { "/>" };
    match (ns, value) {
        (DAV_NAMESPACE, Some(v)) => out.push_str(&format!(
            "{indent}<D:{local}>{}</D:{local}>\n",
            escape_xml(v)
        )),
        (DAV_NAMESPACE, None) => out.push_str(&format!("{indent}<D:{local}{close}\n")),
        ("", Some(v)) => out.push_str(&format!(
            "{indent}<{local} xmlns=\"\">{}</{local}>\n",
            escape_xml(v)
        )),
        ("", None) => out.push_str(&format!("{indent}<{local} xmlns=\"\"{close}\n")),
        (ns, value) => {
            let prefix = reg.prefix(ns);
            let decl = format!("xmlns:{prefix}=\"{}\"", escape_xml(ns));
            match value {
                Some(v) => out.push_str(&format!(
                    "{indent}<{prefix}:{local} {decl}>{}</{prefix}:{local}>\n",
                    escape_xml(v)
                )),
                None => out.push_str(&format!("{indent}<{prefix}:{local} {decl}{close}\n")),
            }
        }
    }
}

/// 渲染一个 `<D:activelock>`；`indent` 为元素前空格数。
pub fn render_activelock(info: &LockInfo, indent: usize) -> String {
    let pad = " ".repeat(indent);
    let owner = info
        .owner
        .as_deref()
        .filter(|v| !v.is_empty())
        .map_or_else(String::new, |v| {
            format!("<D:owner>{}</D:owner>", escape_xml(v))
        });
    format!(
        "{pad}<D:activelock><D:locktype><D:write/></D:locktype><D:lockscope><D:{scope}/></D:lockscope><D:depth>{depth}</D:depth>{owner}<D:timeout>Second-{timeout}</D:timeout><D:locktoken><D:href>{token}</D:href></D:locktoken></D:activelock>\n",
        scope = if info.exclusive {
            "exclusive"
        } else {
            "shared"
        },
        depth = if info.depth_zero { "0" } else { "infinity" },
        timeout = info.timeout_secs.max(1),
        token = escape_xml(&info.token),
    )
}

/// 渲染 PROPFIND 207 XML。
pub fn render_multistatus(
    path: &str,
    entries: &[DavEntry],
    req: &PropfindRequest,
    quota: Option<(i64, Option<i64>)>,
    locks: Option<&LockView>,
) -> String {
    let mut out = String::from(
        "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<D:multistatus xmlns:D=\"DAV:\">\n",
    );
    let mut ns_reg = NsRegistry::default();
    for entry in entries {
        let target = if entry.path.is_empty() {
            path
        } else {
            &entry.path
        };
        let href = format_href(target, entry.is_dir);
        out.push_str("  <D:response>\n");
        out.push_str(&format!("    <D:href>{}</D:href>\n", escape_xml(&href)));
        out.push_str("    <D:propstat>\n      <D:prop>\n");
        let mut emitted: HashSet<String> = HashSet::new();

        macro_rules! prop {
            ($name:expr, $value:expr) => {
                if wants(req, $name) {
                    emitted.insert(dav_key($name));
                    if req.propname {
                        out.push_str(&format!("        <D:{}/>\n", $name));
                    } else {
                        out.push_str(&format!(
                            "        <D:{}>{}</D:{}>\n",
                            $name,
                            escape_xml($value),
                            $name
                        ));
                    }
                }
            };
        }

        let display_name = if entry.path == "/" {
            String::new()
        } else {
            entry
                .path
                .rsplit('/')
                .find(|s| !s.is_empty())
                .unwrap_or("")
                .to_string()
        };
        if !display_name.is_empty() || req.propname || req.allprop || wants(req, "displayname") {
            prop!("displayname", &display_name);
        }
        if req.propname {
            out.push_str("        <D:resourcetype/>\n");
            emitted.insert(dav_key("resourcetype"));
        } else if wants(req, "resourcetype") {
            emitted.insert(dav_key("resourcetype"));
            if entry.is_dir {
                out.push_str("        <D:resourcetype><D:collection/></D:resourcetype>\n");
            } else {
                out.push_str("        <D:resourcetype/>\n");
            }
        }
        // 未知 mtime 时省略该属性（RFC 4918 允许省略未知 live property），
        // 不再用 `Utc::now()` 回退：那会让同一个文件每次 PROPFIND 都“刚修改过”。
        if req.propname {
            if wants(req, "getlastmodified") {
                out.push_str("        <D:getlastmodified/>\n");
                emitted.insert(dav_key("getlastmodified"));
            }
        } else if wants(req, "getlastmodified")
            && let Some(t) = entry.mtime
        {
            prop!("getlastmodified", &iso_time(&t));
        }
        if entry.is_dir {
            // quota = (used_bytes, available_bytes)；比例模式无硬上限时不伪造 available。
            if let Some((used, avail)) = quota {
                prop!("quota-used-bytes", &used.max(0).to_string());
                if let Some(avail) = avail {
                    prop!("quota-available-bytes", &avail.to_string());
                }
            }
        } else {
            prop!("getcontentlength", &entry.size.to_string());
            prop!(
                "getcontenttype",
                entry
                    .content_type
                    .as_deref()
                    .unwrap_or("application/octet-stream")
            );
            // 上游未给 etag 时用确定性哈希回退；与 GET/HEAD 共用 effective_etag。
            prop!("getetag", &effective_etag(entry));
        }
        if req.allprop || req.propname || wants(req, "lockdiscovery") {
            emitted.insert(dav_key("lockdiscovery"));
            if req.propname {
                out.push_str("        <D:lockdiscovery/>\n");
            } else {
                let applicable = locks
                    .and_then(|view| view.by_path.get(target))
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                if applicable.is_empty() {
                    out.push_str("        <D:lockdiscovery/>\n");
                } else {
                    out.push_str("        <D:lockdiscovery>\n");
                    for info in applicable {
                        out.push_str(&render_activelock(info, 8));
                    }
                    out.push_str("        </D:lockdiscovery>\n");
                }
            }
        }
        if req.allprop || req.propname || wants(req, "supportedlock") {
            emitted.insert(dav_key("supportedlock"));
            out.push_str("        <D:supportedlock><D:lockentry><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockentry><D:lockentry><D:lockscope><D:shared/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockentry></D:supportedlock>\n");
        }
        if let Some(props) = locks.and_then(|view| view.dead.get(target)) {
            for (key, value) in props {
                let (ns, local) = prop_key_parts(key);
                let wanted = req.allprop
                    || req.propname
                    || req.propnames.iter().any(|n| {
                        let (req_ns, req_local) = prop_key_parts(n);
                        req_local == local && req_ns == ns
                    });
                if !wanted {
                    continue;
                }
                emitted.insert(format!("{{{ns}}}{local}"));
                write_prop_element(
                    &mut out,
                    "        ",
                    ns,
                    local,
                    if req.propname { None } else { Some(value) },
                    false,
                    &mut ns_reg,
                );
            }
        }
        out.push_str(
            "      </D:prop>\n      <D:status>HTTP/1.1 200 OK</D:status>\n    </D:propstat>\n",
        );
        if !req.allprop && !req.propname {
            // 缺失属性按请求自带的命名空间返回 404，客户端才能按 {ns}local 匹配。
            let mut seen: HashSet<String> = HashSet::new();
            let mut missing: Vec<(&str, &str)> = Vec::new();
            for name in &req.propnames {
                let (ns, local) = prop_key_parts(name);
                let key = format!("{{{ns}}}{local}");
                if !emitted.contains(&key) && seen.insert(key) {
                    missing.push((ns, local));
                }
            }
            if !missing.is_empty() {
                out.push_str("    <D:propstat>\n      <D:prop>\n");
                for (ns, local) in missing {
                    write_prop_element(&mut out, "        ", ns, local, None, false, &mut ns_reg);
                }
                out.push_str("      </D:prop>\n      <D:status>HTTP/1.1 404 Not Found</D:status>\n    </D:propstat>\n");
            }
        }
        out.push_str("  </D:response>\n");
    }
    out.push_str("</D:multistatus>");
    out
}

/// 渲染 PROPPATCH 207：受保护属性返回 403，其余返回 200。
///
/// `props` 为属性 key（Clark 记法或旧格式本地名）；只有 DAV 命名空间的属性会
/// 命中 `protected`，非 DAV 的同名属性是普通 dead property。
pub fn render_proppatch_multistatus(path: &str, props: &[String], protected: &[&str]) -> String {
    let mut ok = Vec::new();
    let mut failed = Vec::new();
    for p in props {
        let (ns, local) = prop_key_parts(p);
        if ns == DAV_NAMESPACE && protected.iter().any(|x| x.eq_ignore_ascii_case(local)) {
            failed.push(p);
        } else {
            ok.push(p);
        }
    }
    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<D:multistatus xmlns:D=\"DAV:\">\n<D:response><D:href>",
    );
    // href 里可能含 `&`/`<`（文件名），必须 XML 转义，否则响应本身不合法。
    xml.push_str(&escape_xml(&format_href(path, false)));
    xml.push_str("</D:href>\n");
    let mut reg = NsRegistry::default();
    if !ok.is_empty() {
        xml.push_str("<D:propstat><D:prop>\n");
        for p in ok {
            let (ns, local) = prop_key_parts(p);
            write_prop_element(&mut xml, "", ns, local, None, true, &mut reg);
        }
        xml.push_str("</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat>\n");
    }
    if !failed.is_empty() {
        xml.push_str("<D:propstat><D:prop>\n");
        for p in failed {
            let (ns, local) = prop_key_parts(p);
            write_prop_element(&mut xml, "", ns, local, None, true, &mut reg);
        }
        xml.push_str("</D:prop><D:status>HTTP/1.1 403 Forbidden</D:status><D:responsedescription>cannot modify protected property</D:responsedescription></D:propstat>\n");
    }
    xml.push_str("</D:response>\n</D:multistatus>");
    xml
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn propfind_empty_body_is_allprop() {
        let req = parse_propfind(b"  \n").unwrap();
        assert!(req.allprop);
        assert!(req.propnames.is_empty());
        assert!(!req.propname);
    }

    #[test]
    fn propfind_parses_allprop_propnames_propname() {
        let body = br#"<D:propfind xmlns:D="DAV:"><D:allprop/><D:prop><D:displayname/><D:getetag/></D:prop><D:propname/></D:propfind>"#;
        let req = parse_propfind(body).unwrap();
        assert!(req.allprop);
        assert!(req.propname);
        assert_eq!(req.propnames, vec!["displayname", "getetag"]);
    }

    #[test]
    fn propfind_rejects_malformed_and_wrong_root() {
        assert!(parse_propfind(b"<D:propfind><D:allprop/>").is_err());
        assert!(parse_propfind(b"<not-propfind/>").is_err());
    }

    #[test]
    fn parse_multistatus_reads_relative_and_absolute_href() {
        let body = br#"<?xml version="1.0"?>
<D:multistatus xmlns:D="DAV:">
 <D:response>
  <D:href>/dav/dir/a%20b.txt</D:href>
  <D:propstat><D:prop>
   <D:resourcetype/><D:getcontentlength>12</D:getcontentlength>
   <D:getlastmodified>Tue, 15 Nov 1994 12:45:26 GMT</D:getlastmodified>
   <D:getetag>"abc"</D:getetag><D:getcontenttype>text/plain</D:getcontenttype>
  </D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat>
 </D:response>
 <D:response>
  <D:href>http://host:8080/dav/dir/</D:href>
  <D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop>
  <D:status>HTTP/1.1 200 OK</D:status></D:propstat>
 </D:response>
 <D:response>
  <D:href>/dav/forbidden.txt</D:href>
  <D:propstat><D:prop><D:getcontentlength>99</D:getcontentlength></D:prop>
  <D:status>HTTP/1.1 403 Forbidden</D:status></D:propstat>
 </D:response>
</D:multistatus>"#;
        let entries = parse_multistatus(body, "/dav/").unwrap();
        assert_eq!(entries.len(), 2);
        let a = entries.iter().find(|e| e.path == "/dir/a b.txt").unwrap();
        assert_eq!(a.size, 12);
        assert_eq!(a.etag.as_deref(), Some("\"abc\""));
        assert_eq!(
            a.mtime,
            Some(Utc.with_ymd_and_hms(1994, 11, 15, 12, 45, 26).unwrap())
        );
        let dir = entries.iter().find(|e| e.path == "/dir").unwrap();
        assert!(dir.is_dir);
        assert_eq!(dir.size, 0);
    }

    #[test]
    fn parse_multistatus_keeps_first_href_when_duplicated() {
        // 同一 response 出现多个 href 时只取第一个，不能拼接成幻影路径。
        let body = br#"<?xml version="1.0"?>
<D:multistatus xmlns:D="DAV:">
 <D:response>
  <D:href>/dav/first.txt</D:href>
  <D:href>/dav/second.txt</D:href>
  <D:propstat><D:prop><D:getcontentlength>12</D:getcontentlength></D:prop>
  <D:status>HTTP/1.1 200 OK</D:status></D:propstat>
 </D:response>
</D:multistatus>"#;
        let entries = parse_multistatus(body, "/dav/").unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].path, "/first.txt");
        assert_eq!(entries[0].size, 12);
    }

    #[test]
    fn render_multistatus_allprop_and_propname() {
        let entry = DavEntry {
            storage_id: None,
            path: "/dir/a.txt".to_string(),
            href: "/dav/dir/a.txt".to_string(),
            is_dir: false,
            size: 5,
            mtime: Some(Utc.with_ymd_and_hms(2020, 1, 2, 3, 4, 5).unwrap()),
            etag: Some("\"e1\"".to_string()),
            content_type: Some("text/plain".to_string()),
        };
        let all = render_multistatus(
            "/dir",
            std::slice::from_ref(&entry),
            &PropfindRequest {
                allprop: true,
                ..Default::default()
            },
            Some((100, Some(50))),
            None,
        );
        assert!(all.starts_with(
            "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<D:multistatus xmlns:D=\"DAV:\">"
        ));
        assert!(all.contains("<D:href>/dav/dir/a.txt</D:href>"));
        assert!(all.contains("<D:getcontentlength>5</D:getcontentlength>"));
        assert!(all.contains("<D:getetag>\"e1\"</D:getetag>"));
        assert!(all.contains("<D:status>HTTP/1.1 200 OK</D:status>"));

        let names = render_multistatus(
            "/dir",
            &[entry],
            &PropfindRequest {
                propname: true,
                ..Default::default()
            },
            None,
            None,
        );
        assert!(names.contains("<D:getcontentlength/>"));
        assert!(names.contains("<D:lockdiscovery/>"));
        assert!(!names.contains(">5</D:getcontentlength>"));
    }

    #[test]
    fn render_multistatus_filters_propnames_and_escapes_href() {
        let entry = DavEntry {
            storage_id: None,
            path: "/a b.txt".to_string(),
            href: "/dav/a b.txt".to_string(),
            is_dir: false,
            size: 1,
            mtime: None,
            etag: None,
            content_type: None,
        };
        let req = PropfindRequest {
            allprop: false,
            propnames: vec!["getetag".to_string()],
            propname: false,
        };
        let xml = render_multistatus("/", &[entry], &req, None, None);
        assert!(xml.contains("<D:href>/dav/a%20b.txt</D:href>"));
        assert!(xml.contains("<D:getetag>"));
        assert!(!xml.contains("<D:getcontentlength>"));
    }

    #[test]
    fn proppatch_multistatus_groups_props() {
        let xml = render_proppatch_multistatus(
            "/a.txt",
            &[
                "displayname".to_string(),
                "D:custom".to_string(),
                "getetag".to_string(),
            ],
            &["getetag"],
        );
        assert!(xml.contains("<D:href>/dav/a.txt</D:href>"));
        assert!(xml.contains("<D:displayname />"));
        assert!(xml.contains("<D:custom />"));
        assert!(xml.contains("<D:getetag />"));
        assert!(xml.contains("<D:status>HTTP/1.1 200 OK</D:status>"));
        assert!(xml.contains("<D:status>HTTP/1.1 403 Forbidden</D:status>"));
    }

    #[test]
    fn href_to_path_strips_full_endpoint_prefix() {
        // 上游 endpoint 带挂载前缀时，必须整体剥离，不能只剥 `/dav`。
        assert_eq!(
            href_to_path(
                "/dav/189/193_2_home/agg/IpacEL/",
                "/dav/189/193_2_home/agg/"
            ),
            "/IpacEL"
        );
        assert_eq!(
            href_to_path("/dav/189/193_2_home/agg/", "/dav/189/193_2_home/agg/"),
            "/"
        );
    }

    #[test]
    fn href_normalization_and_escaping() {
        assert_eq!(normalize_href_path("/dav/a/../b%20c?q=1"), "/dav/b c");
        assert_eq!(href_to_path("http://h/dav/x/y", "/dav/"), "/x/y");
        assert_eq!(format_href("/dir/", true), "/dav/dir/");
        assert_eq!(format_href("/中文 a", false), "/dav/%E4%B8%AD%E6%96%87%20a");
    }

    #[test]
    fn parse_multistatus_decodes_predefined_entities_keeping_spaces() {
        let body = br#"<D:multistatus xmlns:D="DAV:"><D:response>
  <D:href>/dav/Tom &amp; Jerry.txt</D:href>
  <D:propstat><D:prop><D:getcontentlength>3</D:getcontentlength></D:prop>
  <D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response></D:multistatus>"#;
        let entries = parse_multistatus(body, "/dav/").unwrap();
        assert_eq!(entries.len(), 1);
        // `&amp;` 解码为 `&`，且块边界处的空格没有被逐块 trim 掉
        assert_eq!(entries[0].path, "/Tom & Jerry.txt");
        assert_eq!(entries[0].href, "/dav/Tom & Jerry.txt");
    }

    #[test]
    fn parse_multistatus_decodes_numeric_and_unknown_entities() {
        let body = br#"<D:multistatus xmlns:D="DAV:">
 <D:response>
  <D:href>/dav/&#x4E2D;&#25991;.txt</D:href>
  <D:propstat><D:prop><D:getcontentlength>0</D:getcontentlength></D:prop>
  <D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>
 <D:response>
  <D:href>/dav/a&nbsp;b.txt</D:href>
  <D:propstat><D:prop><D:getcontentlength>1</D:getcontentlength></D:prop>
  <D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>
</D:multistatus>"#;
        let entries = parse_multistatus(body, "/dav/").unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].path, "/中文.txt");
        // 未知实体原样保留，不静默丢弃
        assert_eq!(entries[1].path, "/a&nbsp;b.txt");
    }

    #[test]
    fn parse_multistatus_accepts_cdata_status() {
        let body = br#"<D:multistatus xmlns:D="DAV:"><D:response>
  <D:href>/dav/c.txt</D:href>
  <D:propstat><D:prop><D:getcontentlength>7</D:getcontentlength></D:prop>
  <D:status><![CDATA[HTTP/1.1 200 OK]]></D:status></D:propstat></D:response></D:multistatus>"#;
        let entries = parse_multistatus(body, "/dav/").unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].size, 7);
    }

    #[test]
    fn parse_multistatus_tolerates_dangling_amp() {
        let body = br#"<D:multistatus xmlns:D="DAV:"><D:response>
  <D:href>/dav/a&b.txt</D:href>
  <D:propstat><D:prop><D:getcontentlength>1</D:getcontentlength></D:prop>
  <D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response></D:multistatus>"#;
        let entries = parse_multistatus(body, "/dav/").unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].path, "/a&b.txt");
    }

    #[test]
    fn propfind_tolerates_dangling_amp() {
        // 畸形 body 不该让整个请求 500；根元素校验仍然生效
        assert!(parse_propfind(b"<D:propfind>A & B</D:propfind>").is_ok());
        assert!(parse_propfind(b"<D:not-propfind>A & B</D:not-propfind>").is_err());
    }

    #[test]
    fn percent_decode_segment_preserves_encoded_slash() {
        assert_eq!(percent_decode_segment("a%20b"), "a b");
        assert_eq!(percent_decode_segment("a%2Fb"), "a%2Fb");
        assert_eq!(percent_decode_segment("a%2fb"), "a%2fb");
        assert_eq!(percent_decode_segment("%E4%B8%AD"), "中");
        // 非法/截断序列原样保留
        assert_eq!(percent_decode_segment("100%"), "100%");
        assert_eq!(percent_decode_segment("a%zz"), "a%zz");
    }

    #[test]
    fn percent_decode_segment_keeps_invalid_utf8_encoded() {
        // 非 UTF-8 字节（如 %FC）解码失败时必须原样返回输入，
        // 不能被 lossy 解码替换成 U+FFFD 而篡改文件名。
        assert_eq!(percent_decode_segment("%FC"), "%FC");
        assert_eq!(percent_decode_segment("a%FCb"), "a%FCb");
        assert_eq!(percent_decode_segment("%FF%FE"), "%FF%FE");
        // 合法 UTF-8 仍正常解码
        assert_eq!(percent_decode_segment("%E4%B8%AD%E6%96%87"), "中文");
    }

    #[test]
    fn normalize_href_path_folds_after_segment_decode() {
        // `%2F` 不得解码成新的路径层级
        assert_eq!(normalize_href_path("/dav/a%2Fb"), "/dav/a%2Fb");
        assert_eq!(normalize_href_path("/dav/a%2fb"), "/dav/a%2fb");
        // 整段 `%2e%2e` 解码为 `..` 后仍要折叠
        assert_eq!(normalize_href_path("/dav/a/%2e%2e/b"), "/dav/b");
        assert_eq!(normalize_href_path("/dav/a/./b/../c"), "/dav/a/c");
        // 段内并非整体 `..` 的部分不折叠（`a%2e%2e` → `a..`）
        assert_eq!(normalize_href_path("/dav/a%2e%2e/b"), "/dav/a../b");
    }

    #[test]
    fn normalize_decoded_path_does_not_decode_again() {
        assert_eq!(normalize_decoded_path("/a/./b/../c"), "/a/c");
        assert_eq!(normalize_decoded_path("/a%20b"), "/a%20b");
        assert_eq!(normalize_decoded_path(""), "/");
        assert_eq!(normalize_decoded_path("/a?x=1#f"), "/a?x=1#f");
    }

    #[test]
    fn format_href_does_not_double_decode_percent() {
        assert_eq!(format_href("/a%20b", false), "/dav/a%2520b");
        assert_eq!(format_href("/a b", false), "/dav/a%20b");
    }

    #[test]
    fn proppatch_multistatus_escapes_href() {
        let xml = render_proppatch_multistatus("/a&b.txt", &[], &[]);
        assert!(xml.contains("<D:href>/dav/a&amp;b.txt</D:href>"));
        assert!(!xml.contains("<D:href>/dav/a&b.txt</D:href>"));
    }

    #[test]
    fn status_is_ok_requires_exact_200() {
        assert!(status_is_ok("HTTP/1.1 200 OK"));
        assert!(status_is_ok("HTTP/1.1 200"));
        assert!(!status_is_ok("HTTP/1.1 2000 OK"));
        assert!(!status_is_ok("HTTP/1.1 403 Forbidden"));
        assert!(!status_is_ok("HTTP/1.1 OK"));
        assert!(!status_is_ok(""));
    }

    #[test]
    fn parse_multistatus_ignores_non_200_propstat() {
        let body = br#"<D:multistatus xmlns:D="DAV:"><D:response>
  <D:href>/dav/x</D:href>
  <D:propstat><D:prop><D:getcontentlength>1</D:getcontentlength></D:prop>
  <D:status>HTTP/1.1 2000 OK</D:status></D:propstat></D:response></D:multistatus>"#;
        assert!(parse_multistatus(body, "/dav/").unwrap().is_empty());
    }

    fn file_entry(path: &str, mtime: Option<DateTime<Utc>>, etag: Option<String>) -> DavEntry {
        DavEntry {
            storage_id: None,
            path: path.to_string(),
            href: format!("/dav{path}"),
            is_dir: false,
            size: 42,
            mtime,
            etag,
            content_type: None,
        }
    }

    #[test]
    fn render_multistatus_omits_unknown_mtime() {
        let entry = file_entry("/d/f", None, Some("\"e\"".to_string()));
        let all = render_multistatus(
            "/d",
            std::slice::from_ref(&entry),
            &PropfindRequest {
                allprop: true,
                ..Default::default()
            },
            None,
            None,
        );
        assert!(!all.contains("getlastmodified"));
        // propname 仍列出该属性（空元素）
        let names = render_multistatus(
            "/d",
            &[entry],
            &PropfindRequest {
                propname: true,
                ..Default::default()
            },
            None,
            None,
        );
        assert!(names.contains("<D:getlastmodified/>"));
    }

    #[test]
    fn etag_fallback_is_deterministic_fnv1a() {
        assert_eq!(fnv1a(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a(b"a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(fnv1a(b"foobar"), 0x8594_4171_f739_67e8);

        let mtime = Utc.with_ymd_and_hms(2020, 1, 2, 3, 4, 5).unwrap();
        let req = PropfindRequest {
            allprop: true,
            ..Default::default()
        };
        let entry = file_entry("/d/f", Some(mtime), None);
        let first = render_multistatus("/d", std::slice::from_ref(&entry), &req, None, None);
        let second = render_multistatus("/d", &[entry], &req, None, None);
        assert_eq!(first, second);
        assert!(first.contains("<D:getetag>\"0ae8799c9b02016f-15e5f2d5e8263200-2a\"</D:getetag>"));

        // 不同路径得到不同回退 etag
        let other = render_multistatus(
            "/d",
            &[file_entry("/d/g", Some(mtime), None)],
            &req,
            None,
            None,
        );
        assert!(!other.contains("0ae8799c9b02016f"));
    }

    #[test]
    fn percent_encode_uses_hex_table() {
        assert_eq!(
            percent_encode("abcXYZ019-_.~!$&'()*+,;=:@"),
            "abcXYZ019-_.~!$&'()*+,;=:@"
        );
        assert_eq!(percent_encode("a b/"), "a%20b%2F");
        assert_eq!(percent_encode("中"), "%E4%B8%AD");
    }

    #[test]
    fn propfind_propnames_keep_namespaces() {
        let body = br#"<D:propfind xmlns:D="DAV:" xmlns:X="http://example.com/x">
            <D:prop><D:getetag/><X:foo/><nonamespace xmlns=""/></D:prop>
        </D:propfind>"#;
        let req = parse_propfind(body).unwrap();
        // DAV 命名空间保持裸本地名（与 live 属性、旧调用方兼容），其它命名空间用 Clark 记法。
        assert_eq!(
            req.propnames,
            vec![
                "getetag".to_string(),
                "{http://example.com/x}foo".to_string(),
                "{}nonamespace".to_string(),
            ]
        );
    }

    #[test]
    fn propfind_rejects_invalid_namespace_declarations() {
        // litmus propfind_invalid2：`xmlns:bar=""` 是非法声明，必须让接口层返回 400。
        let body =
            br#"<D:propfind xmlns:D="DAV:"><D:prop><bar:foo xmlns:bar=""/></D:prop></D:propfind>"#;
        assert!(parse_propfind(body).is_err());
        // 未绑定前缀同样拒绝，不能静默当成无命名空间属性。
        let body = br#"<D:propfind xmlns:D="DAV:"><D:prop><bar:foo/></D:prop></D:propfind>"#;
        assert!(parse_propfind(body).is_err());
    }

    #[test]
    fn proppatch_keeps_namespaces_and_decodes_char_refs() {
        let body = br#"<propertyupdate xmlns="DAV:">
            <set><prop>
                <custom xmlns="http://example.com/x">value</custom>
                <nonamespace xmlns="">other</nonamespace>
                <high xmlns="http://example.com/x">&#65536;</high>
            </prop></set>
            <remove><prop><gone xmlns="http://example.com/x"/></prop></remove>
        </propertyupdate>"#;
        let ops = parse_proppatch(body).unwrap();
        assert_eq!(ops.len(), 4);
        assert_eq!(ops[0].name, "{http://example.com/x}custom");
        assert_eq!(ops[0].value.as_deref(), Some("value"));
        assert_eq!(ops[1].name, "{}nonamespace");
        assert_eq!(ops[1].value.as_deref(), Some("other"));
        // 高 Unicode 字符引用要解码成真实字符，否则回读时值不相等。
        assert_eq!(ops[2].name, "{http://example.com/x}high");
        assert_eq!(ops[2].value.as_deref(), Some("\u{10000}"));
        assert_eq!(ops[3].name, "{http://example.com/x}gone");
        assert_eq!(ops[3].value, None);
    }

    #[test]
    fn render_multistatus_renders_dead_props_per_namespace() {
        let entry = file_entry("/d/f", None, Some("\"e\"".to_string()));
        let mut view = LockView::default();
        view.dead.insert(
            "/d/f".to_string(),
            vec![
                ("{DAV:}custom".to_string(), "a".to_string()),
                ("{http://example.com/x}prop0".to_string(), "v0".to_string()),
                ("{}plain".to_string(), "p".to_string()),
            ],
        );
        let req = PropfindRequest {
            allprop: false,
            propnames: vec![
                "{http://example.com/x}prop0".to_string(),
                "{}plain".to_string(),
                "{http://example.com/x}missing".to_string(),
            ],
            propname: false,
        };
        let xml = render_multistatus("/d", &[entry], &req, None, Some(&view));
        assert!(xml.contains("<P:prop0 xmlns:P=\"http://example.com/x\">v0</P:prop0>"));
        // 无命名空间必须显式 `xmlns=""`，否则会被外层默认命名空间吞掉。
        assert!(xml.contains("<plain xmlns=\"\">p</plain>"));
        assert!(xml.contains("<P:missing xmlns:P=\"http://example.com/x\"/>"));
        assert!(xml.contains("HTTP/1.1 404 Not Found"));
        // 未请求的 DAV dead property 不出现在响应里。
        assert!(!xml.contains("custom"));
    }
}
