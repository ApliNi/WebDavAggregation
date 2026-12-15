//! HTTP conditional request evaluation (RFC 9110) and WebDAV If header.
//!
//! ETags are stored in canonical form (`"tag"` or `W/"tag"`). If-Match uses
//! strong comparison, If-None-Match uses weak comparison; a weak validator can
//! never satisfy If-Match.

use axum::http::{HeaderMap, StatusCode};

use crate::xml::{DavEntry, effective_etag};

#[derive(Clone, Debug, PartialEq, Eq)]
struct EntityTag {
    weak: bool,
    opaque: String,
}

fn parse_tag(raw: &str) -> Option<EntityTag> {
    let value = raw.trim().trim_end_matches(',');
    if value == "*" {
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
    Some(EntityTag {
        weak,
        opaque: opaque.to_string(),
    })
}

/// Split an If-Match/If-None-Match list without breaking ETags containing commas.
fn split_list(value: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut quoted = false;
    for (i, b) in value.bytes().enumerate() {
        match b {
            b'"' => quoted = !quoted,
            b',' if !quoted => {
                out.push(value[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
    }
    out.push(value[start..].trim());
    out
}

fn strong_match(a: &EntityTag, b: &EntityTag) -> bool {
    !a.weak && !b.weak && a.opaque == b.opaque
}

fn weak_match(a: &EntityTag, b: &EntityTag) -> bool {
    a.opaque == b.opaque
}

fn entry_tag(entry: &DavEntry) -> EntityTag {
    parse_tag(&effective_etag(entry)).unwrap_or(EntityTag {
        weak: false,
        opaque: String::new(),
    })
}

fn matches(header: &str, entry: &DavEntry, strong: bool) -> bool {
    let current = entry_tag(entry);
    split_list(header)
        .into_iter()
        .filter_map(parse_tag)
        .any(|tag| {
            if strong {
                strong_match(&tag, &current)
            } else {
                weak_match(&tag, &current)
            }
        })
}

fn parse_http_date(value: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::parse_from_rfc2822(value)
        .ok()
        .map(|t| t.with_timezone(&chrono::Utc))
}

/// Evaluate fetch-style conditions: returns 304 when a read may be served from cache.
pub fn check_read(headers: &HeaderMap, entry: &DavEntry) -> Option<StatusCode> {
    if let Some(im) = headers.get("if-match").and_then(|v| v.to_str().ok()) {
        if im.trim() != "*" && !matches(im, entry, true) {
            return Some(StatusCode::PRECONDITION_FAILED);
        }
        if im.trim() == "*" {
            // A GET target exists here, so "*" matches.
        }
    } else if let Some(ius) = headers
        .get("if-unmodified-since")
        .and_then(|v| v.to_str().ok())
        && let (Some(mtime), Some(limit)) = (entry.mtime, parse_http_date(ius))
        && mtime > limit
    {
        return Some(StatusCode::PRECONDITION_FAILED);
    }

    if let Some(inm) = headers.get("if-none-match").and_then(|v| v.to_str().ok()) {
        if inm.trim() == "*" || matches(inm, entry, false) {
            return Some(StatusCode::NOT_MODIFIED);
        }
    } else if let Some(ims) = headers
        .get("if-modified-since")
        .and_then(|v| v.to_str().ok())
        && let (Some(mtime), Some(limit)) = (entry.mtime, parse_http_date(ims))
        && mtime <= limit
    {
        return Some(StatusCode::NOT_MODIFIED);
    }
    None
}

/// Evaluate unsafe-method preconditions: returns 412 when the write must not run.
pub fn check_write(headers: &HeaderMap, existing: Option<&DavEntry>) -> Option<StatusCode> {
    if let Some(im) = headers.get("if-match").and_then(|v| v.to_str().ok()) {
        let ok = existing.is_some_and(|entry| im.trim() == "*" || matches(im, entry, true));
        if !ok {
            return Some(StatusCode::PRECONDITION_FAILED);
        }
    } else if let Some(ius) = headers
        .get("if-unmodified-since")
        .and_then(|v| v.to_str().ok())
        && let Some(entry) = existing
        && let (Some(mtime), Some(limit)) = (entry.mtime, parse_http_date(ius))
        && mtime > limit
    {
        return Some(StatusCode::PRECONDITION_FAILED);
    }

    if let Some(inm) = headers.get("if-none-match").and_then(|v| v.to_str().ok()) {
        let matched = if inm.trim() == "*" {
            existing.is_some()
        } else {
            existing.is_some_and(|entry| matches(inm, entry, false))
        };
        if matched {
            return Some(StatusCode::PRECONDITION_FAILED);
        }
    }
    None
}

/// A parsed WebDAV If header, evaluated as a boolean over the current resource.
pub fn check_if_header(
    headers: &HeaderMap,
    entry: Option<&DavEntry>,
    valid_tokens: &[String],
    submitted_tokens: &[String],
) -> Option<StatusCode> {
    let value = headers.get("if").and_then(|v| v.to_str().ok())?;
    match eval_if(value, entry, valid_tokens, submitted_tokens) {
        Some(true) => None,
        _ => Some(StatusCode::PRECONDITION_FAILED),
    }
}

/// Grammar (simplified): list = "(" *( "Not" (token|etag) | (token|etag)) ")" ...
/// Lists are OR'ed; conditions inside one list are AND'ed.
fn eval_if(
    value: &str,
    entry: Option<&DavEntry>,
    valid_tokens: &[String],
    submitted_tokens: &[String],
) -> Option<bool> {
    let mut any_list = false;
    let mut list_true = false;
    let bytes = value.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        // Tagged-list: `<resource-uri>` 前缀只标识目标资源，条件仍在后续列表内。
        if bytes[i] == b'<' {
            let close = value[i..].find('>')? + i;
            i = close + 1;
            continue;
        }
        if bytes[i] != b'(' {
            return None;
        }
        i += 1;
        any_list = true;
        let mut all_true = true;
        loop {
            while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            if i >= bytes.len() {
                return None;
            }
            if bytes[i] == b')' {
                i += 1;
                break;
            }
            let not = value[i..].starts_with("Not");
            if not {
                i += 3;
                while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                    i += 1;
                }
            }
            let (cond, is_token, next) =
                parse_condition(value, i, entry, valid_tokens, submitted_tokens)?;
            i = next;
            all_true &= if not { !cond } else { cond };
            if is_token {
                // `<token> ["etag"]`：ETag 是独立的 AND 条件，不受 Not 影响。
                while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                    i += 1;
                }
                if bytes.get(i) == Some(&b'[') {
                    let close = value[i..].find(']')? + i;
                    let tag = &value[i + 1..close];
                    i = close + 1;
                    let etag_ok = entry
                        .and_then(|e| parse_tag(tag).map(|want| want.opaque == entry_tag(e).opaque))
                        .unwrap_or(false);
                    all_true &= etag_ok;
                }
            }
        }
        list_true |= all_true;
    }
    any_list.then_some(list_true)
}

fn parse_condition(
    value: &str,
    mut i: usize,
    entry: Option<&DavEntry>,
    valid_tokens: &[String],
    submitted_tokens: &[String],
) -> Option<(bool, bool, usize)> {
    let bytes = value.as_bytes();
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    if bytes.get(i) == Some(&b'<') {
        let close = value[i..].find('>')? + i;
        let token = value[i + 1..close].trim();
        let token_ok = token != "DAV:no-lock"
            && valid_tokens.iter().any(|t| t == token)
            && submitted_tokens.iter().any(|t| t == token);
        Some((token_ok, true, close + 1))
    } else if bytes.get(i) == Some(&b'[') {
        let close = value[i..].find(']')? + i;
        let tag = &value[i + 1..close];
        let etag_ok = entry
            .and_then(|e| parse_tag(tag).map(|want| want.opaque == entry_tag(e).opaque))
            .unwrap_or(false);
        Some((etag_ok, false, close + 1))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::upstream_id::UpstreamId;
    use chrono::{TimeZone, Utc};

    fn entry(etag: &str) -> DavEntry {
        DavEntry {
            storage_id: Some(UpstreamId::new("a").unwrap()),
            path: "/f".into(),
            href: "/dav/f".into(),
            is_dir: false,
            size: 1,
            mtime: Some(Utc.timestamp_opt(100, 0).unwrap()),
            etag: Some(etag.into()),
            content_type: None,
        }
    }

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.insert(
                axum::http::header::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                v.parse().unwrap(),
            );
        }
        h
    }

    #[test]
    fn if_match_requires_strong_tag() {
        let e = entry("W/\"weak\"");
        assert_eq!(
            check_read(&headers(&[("if-match", "W/\"weak\"")]), &e),
            Some(StatusCode::PRECONDITION_FAILED)
        );
        assert_eq!(
            check_read(&headers(&[("if-match", "\"weak\"")]), &e),
            Some(StatusCode::PRECONDITION_FAILED)
        );
        let strong = entry("\"strong\"");
        assert_eq!(
            check_read(&headers(&[("if-match", "\"strong\"")]), &strong),
            None
        );
    }

    #[test]
    fn if_none_match_uses_weak_comparison() {
        let e = entry("\"tag\"");
        assert_eq!(
            check_read(&headers(&[("if-none-match", "W/\"tag\"")]), &e),
            Some(StatusCode::NOT_MODIFIED)
        );
        assert_eq!(
            check_read(&headers(&[("if-none-match", "\"other\"")]), &e),
            None
        );
    }

    #[test]
    fn write_preconditions() {
        let e = entry("\"tag\"");
        assert_eq!(
            check_write(&headers(&[("if-match", "\"tag\"")]), Some(&e)),
            None
        );
        assert_eq!(
            check_write(&headers(&[("if-match", "\"old\"")]), Some(&e)),
            Some(StatusCode::PRECONDITION_FAILED)
        );
        assert_eq!(
            check_write(&headers(&[("if-none-match", "*")]), Some(&e)),
            Some(StatusCode::PRECONDITION_FAILED)
        );
    }

    #[test]
    fn dav_if_header_complex_bogus_is_false() {
        let e = entry("\"etag\"");
        let value = "(<urn:uuid:lock> [\"bogus\"]) (Not <DAV:no-lock> [\"bogus\"])";
        assert!(
            eval_if(
                value,
                Some(&e),
                &["urn:uuid:lock".into()],
                &["urn:uuid:lock".into()]
            ) == Some(false)
        );
    }
}
