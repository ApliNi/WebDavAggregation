//! WebDAV 发现：向单个上游发 PROPFIND 并解析为聚合路径条目。

use axum::body::to_bytes;
use http::StatusCode;

use crate::logger::{Level, log};
use crate::upstream::{UpstreamClient, UpstreamError};
use crate::xml::{DavEntry, parse_multistatus};

/// 单个 PROPFIND 响应体的上限，防止异常上游拖垮内存。
const MAX_PROPFIND_BYTES: usize = 16 * 1024 * 1024;

/// 对单个上游执行 PROPFIND，解析响应。
/// 仅 404/410 视为“该上游没有此资源”；其它非 2xx 状态原样返回为错误，
/// 避免把鉴权失败、服务端故障折叠成空列表。读取或解析响应体失败视为上游故障。
pub async fn discover(
    client: &UpstreamClient,
    path: &str,
    depth: &str,
) -> Result<Vec<DavEntry>, UpstreamError> {
    let resp = client.propfind(path, depth).await?;
    if resp.status == StatusCode::NOT_FOUND || resp.status == StatusCode::GONE {
        // 404/410 是存在性探测的常规结果（PUT/MKCOL/DELETE 前），不刷日志。
        return Ok(Vec::new());
    }
    if resp.status != StatusCode::MULTI_STATUS && !resp.status.is_success() {
        log(
            Level::Warn,
            "DAV",
            &format!(
                "PROPFIND {path} on storage {} returned {}",
                client.id(),
                resp.status
            ),
        );
        return Err(UpstreamError::Status(resp.status));
    }
    let body = to_bytes(resp.body, MAX_PROPFIND_BYTES).await.map_err(|e| {
        log(
            Level::Warn,
            "DAV",
            &format!(
                "read PROPFIND {path} from storage {} failed: {e}",
                client.id()
            ),
        );
        UpstreamError::Status(StatusCode::BAD_GATEWAY)
    })?;
    let base = client.endpoint().path();
    let mut entries = parse_multistatus(&body, base).map_err(|e| {
        log(
            Level::Warn,
            "DAV",
            &format!(
                "parse PROPFIND {path} from storage {} failed: {e}",
                client.id()
            ),
        );
        UpstreamError::Status(StatusCode::BAD_GATEWAY)
    })?;
    let id = client.id().clone();
    for entry in &mut entries {
        entry.storage_id = Some(id.clone());
    }
    Ok(entries)
}

/// 按 path 合并，winner：目录 > 文件；文件按 mtime 新者优先；mtime 相同或缺失按 storage_id 字典序小者优先。
/// 返回按 path 升序排序的结果。
pub fn merge_entries(entries: Vec<DavEntry>) -> Vec<DavEntry> {
    let mut grouped: std::collections::HashMap<String, DavEntry> = std::collections::HashMap::new();
    for entry in entries {
        // 路径已在 xml 层规范化（无尾部斜杠，根目录 `/` 除外），这里无需再处理。
        match grouped.get_mut(&entry.path) {
            Some(cur) => {
                if winner_prefers(&entry, cur) {
                    *cur = entry;
                }
            }
            None => {
                grouped.insert(entry.path.clone(), entry);
            }
        }
    }
    let mut out: Vec<_> = grouped.into_values().collect();
    out.sort_by(|a, b| a.path.cmp(&b.path));
    out
}

/// winner 判定：目录胜文件；mtime 新胜旧、有胜无；相同/缺失时 storage_id 字典序小者胜
/// （`None` 视为未绑定上游，排在最前）。
pub fn winner_prefers(a: &DavEntry, b: &DavEntry) -> bool {
    if a.is_dir != b.is_dir {
        return a.is_dir;
    }
    match (a.mtime, b.mtime) {
        (Some(x), Some(y)) if x != y => x > y,
        (Some(_), None) => true,
        (None, Some(_)) => false,
        _ => a.storage_id < b.storage_id,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::upstream_id::UpstreamId;
    use chrono::{TimeZone, Utc};

    fn entry(id: &str, path: &str, is_dir: bool, secs: i64) -> DavEntry {
        DavEntry {
            storage_id: Some(UpstreamId::new(id).unwrap()),
            path: path.to_string(),
            href: format!("/dav{path}"),
            is_dir,
            size: 0,
            mtime: if secs >= 0 {
                Some(Utc.timestamp_opt(secs, 0).unwrap())
            } else {
                None
            },
            etag: None,
            content_type: None,
        }
    }

    #[test]
    fn merge_directory_wins() {
        let got = merge_entries(vec![
            entry("1", "/dir", false, 100),
            entry("2", "/dir", true, -1),
        ]);
        assert_eq!(got.len(), 1);
        assert!(got[0].is_dir);
        assert_eq!(got[0].storage_id.as_ref().map(|i| i.as_str()), Some("2"));
    }

    #[test]
    fn merge_newest_mtime_wins() {
        let got = merge_entries(vec![
            entry("1", "/f", false, 100),
            entry("2", "/f", false, 200),
        ]);
        assert_eq!(got[0].storage_id.as_ref().map(|i| i.as_str()), Some("2"));
    }

    #[test]
    fn merge_same_or_missing_mtime_smaller_id_wins() {
        let got = merge_entries(vec![
            entry("9", "/a", false, -1),
            entry("3", "/a", false, 100),
            entry("7", "/a", false, -1),
        ]);
        assert_eq!(got[0].storage_id.as_ref().map(|i| i.as_str()), Some("3"));

        let got = merge_entries(vec![
            entry("9", "/b", false, -1),
            entry("3", "/b", false, -1),
        ]);
        assert_eq!(got[0].storage_id.as_ref().map(|i| i.as_str()), Some("3"));
    }

    #[test]
    fn merge_lexical_tie_break_differs_from_numeric() {
        // 字典序下 "10" < "9"，与数值序相反。
        let got = merge_entries(vec![
            entry("9", "/f", false, 100),
            entry("10", "/f", false, 100),
        ]);
        assert_eq!(got[0].storage_id.as_ref().map(|i| i.as_str()), Some("10"));
    }

    #[test]
    fn merge_sorts_by_path() {
        let got = merge_entries(vec![
            entry("1", "/z/file", false, 0),
            entry("2", "/a", true, -1),
        ]);
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].path, "/a");
        assert!(got[0].is_dir);
        assert_eq!(got[1].path, "/z/file");
    }
}
