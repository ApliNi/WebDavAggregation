use serde::{Deserialize, Deserializer};
use std::collections::HashSet;
use std::time::Duration;

use crate::upstream_id::UpstreamId;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Capacity {
    Limit { bytes: u64 },
    Ratio { weight: f64 },
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawAuth {
    pub user: String,
    pub pass: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawUpstream {
    pub id: UpstreamId,
    pub url: String,
    #[serde(default)]
    pub user: String,
    #[serde(default)]
    pub pass: String,
    pub capacity: String,
    /// 单上游同时发起的请求数上限；0 表示不限。
    #[serde(default = "default_concurrency")]
    pub concurrency: usize,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawConfig {
    pub listen: String,
    #[serde(default)]
    pub auth: Option<RawAuth>,
    #[serde(default)]
    pub proxy: Option<String>,
    #[serde(default = "default_scan_interval")]
    pub scan_interval: Option<String>,
    /// 聚合器同时处理的下游请求数上限；0 表示不限，超限返回 503。
    #[serde(default = "default_max_requests")]
    pub max_requests: usize,
    /// 上游连接失败或返回错误时是否让整个请求失败；默认 true。
    /// 设为 false 时忽略失败上游，继续使用其余正常上游的数据。
    #[serde(default = "default_fail_on_upstream_error")]
    pub fail_on_upstream_error: bool,
    pub upstream: Vec<RawUpstream>,
}

#[derive(Clone, Debug)]
pub struct AuthConfig {
    pub user: String,
    pub pass: String,
}

#[derive(Clone, Debug)]
pub struct UpstreamConfig {
    pub id: UpstreamId,
    pub url: String,
    pub user: String,
    pub pass: String,
    pub capacity: Capacity,
    /// 单上游同时发起的请求数上限；0 表示不限。
    pub concurrency: usize,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub listen: String,
    pub auth: Option<AuthConfig>,
    pub proxy: Option<String>,
    pub upstream: Vec<UpstreamConfig>,
    pub scan_interval: Option<Duration>,
    /// 聚合器同时处理的下游请求数上限；0 表示不限，超限返回 503。
    pub max_requests: usize,
    /// 上游连接失败或返回错误时是否让整个请求失败；默认 true。
    /// 设为 false 时忽略失败上游，继续使用其余正常上游的数据。
    pub fail_on_upstream_error: bool,
}

/// 默认 13 天：质数周期与按小时检查、按周/按月等运维节奏不易对齐，
/// 到期时间更分散，避免多个存储/实例在同一天集中全量扫描。
pub fn default_scan_interval() -> Option<String> {
    Some("13d".to_string())
}

/// 默认单上游并发上限 8；0 表示不限。
fn default_concurrency() -> usize {
    8
}

/// 默认聚合器并发上限 64；0 表示不限。
fn default_max_requests() -> usize {
    64
}

/// 默认上游错误直接让请求失败（fail-closed）。
fn default_fail_on_upstream_error() -> bool {
    true
}

impl<'de> Deserialize<'de> for Capacity {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        parse_capacity(&s).map_err(serde::de::Error::custom)
    }
}

const KB: f64 = 1024.0;
const MB: f64 = 1024.0 * KB;
const GB: f64 = 1024.0 * MB;
const TB: f64 = 1024.0 * GB;
const PB: f64 = 1024.0 * TB;
const EB: f64 = 1024.0 * PB;

pub fn parse_capacity(s: &str) -> Result<Capacity, String> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Err("capacity string cannot be empty".into());
    }
    let s = trimmed.strip_prefix('+').unwrap_or(trimmed);
    if s.starts_with('-') {
        return Err(format!("capacity cannot be negative: {trimmed}"));
    }
    let i = s
        .char_indices()
        .find(|(_, c)| !c.is_ascii_digit() && *c != '.')
        .map_or(s.len(), |(i, _)| i);
    if i == 0 {
        return Err(format!("invalid capacity format: {trimmed:?}"));
    }
    let num: f64 = s[..i]
        .parse()
        .map_err(|_| format!("invalid positive numeric value in {trimmed:?}"))?;
    if !num.is_finite() || num <= 0.0 {
        return Err(format!("invalid positive numeric value in {trimmed:?}"));
    }
    let unit = s[i..].trim().to_ascii_uppercase();
    if unit.is_empty() {
        return Ok(Capacity::Ratio { weight: num });
    }
    let mult = match unit.as_str() {
        "B" => 1.0,
        "K" | "KB" | "KIB" => KB,
        "M" | "MB" | "MIB" => MB,
        "G" | "GB" | "GIB" => GB,
        "T" | "TB" | "TIB" => TB,
        "P" | "PB" | "PIB" => PB,
        "E" | "EB" | "EIB" => EB,
        _ => return Err(format!("unknown capacity unit {unit:?} in {trimmed:?}")),
    };
    let bytes = num * mult;
    if bytes > u64::MAX as f64 {
        return Err(format!("capacity overflow: {trimmed}"));
    }
    let bytes = bytes.round() as u64;
    if bytes == 0 {
        return Err(format!("capacity cannot be zero: {trimmed}"));
    }
    Ok(Capacity::Limit { bytes })
}

fn parse_duration(s: &str) -> Option<Duration> {
    let s = s.trim();
    if s.is_empty() || s == "0" || s == "0s" {
        return Some(Duration::ZERO);
    }
    let split = s
        .char_indices()
        .find(|(_, c)| c.is_ascii_alphabetic())
        .map_or((s.len(), s.len()), |(i, _)| (i, i));
    let (num, unit) = (&s[..split.0], &s[split.1..]);
    let n: f64 = num.parse().ok()?;
    let secs = match unit.to_ascii_lowercase().as_str() {
        "d" | "day" | "days" => n * 86400.0,
        "h" | "hour" | "hours" => n * 3600.0,
        "m" | "min" | "mins" => n * 60.0,
        "s" | "sec" | "secs" | "" => n,
        _ => return None,
    };
    if secs < 0.0 || !secs.is_finite() {
        return None;
    }
    // `from_secs_f64` 在超出 Duration 上限时会 panic，配置错误不应该让进程崩溃。
    Duration::try_from_secs_f64(secs).ok()
}

pub fn load(path: &str) -> anyhow::Result<Config> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| anyhow::anyhow!("failed to read config {path}: {e}"))?;
    let raw: RawConfig = serde_yaml::from_str(&text)
        .map_err(|e| anyhow::anyhow!("failed to parse config {path}: {e}"))?;
    if raw.listen.trim().is_empty() {
        return Err(anyhow::anyhow!("config error: listen must not be empty"));
    }
    if let Some(ref a) = raw.auth
        && (a.user.is_empty() || a.pass.is_empty())
    {
        return Err(anyhow::anyhow!(
            "config error: auth requires both user and pass"
        ));
    }
    if raw.upstream.is_empty() {
        return Err(anyhow::anyhow!(
            "config error: upstream list must not be empty"
        ));
    }
    let mut ids = HashSet::new();
    let mut has_limit = false;
    let mut has_ratio = false;
    let mut upstream = Vec::with_capacity(raw.upstream.len());
    for (i, u) in raw.upstream.into_iter().enumerate() {
        if !ids.insert(u.id.clone()) {
            return Err(anyhow::anyhow!(
                "config error: upstream[{i}] id {:?} must be unique",
                u.id.as_str()
            ));
        }
        if (u.user.is_empty()) != (u.pass.is_empty()) {
            return Err(anyhow::anyhow!(
                "config error: upstream[{i}] auth requires both user and pass"
            ));
        }
        let parsed = parse_capacity(&u.capacity)
            .map_err(|e| anyhow::anyhow!("config error: upstream[{i}] invalid capacity: {e}"))?;
        match parsed {
            Capacity::Limit { .. } => has_limit = true,
            Capacity::Ratio { .. } => has_ratio = true,
        }
        let url = url::Url::parse(&u.url)
            .map_err(|e| anyhow::anyhow!("config error: upstream[{i}] invalid url: {e}"))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(anyhow::anyhow!(
                "config error: upstream[{i}] url must be http/https"
            ));
        }
        upstream.push(UpstreamConfig {
            id: u.id,
            url: u.url.trim_end_matches('/').to_string(),
            user: u.user,
            pass: u.pass,
            capacity: parsed,
            concurrency: u.concurrency,
        });
    }
    if has_limit && has_ratio {
        return Err(anyhow::anyhow!(
            "config error: capacity modes cannot be mixed (limit and ratio)"
        ));
    }
    if let Some(ref p) = raw.proxy
        && !p.trim().is_empty()
    {
        let pu = url::Url::parse(p)
            .map_err(|e| anyhow::anyhow!("config error: invalid proxy url: {e}"))?;
        if !matches!(pu.scheme(), "http" | "https" | "socks5") {
            return Err(anyhow::anyhow!(
                "config error: proxy url must be http/https/socks5"
            ));
        }
    }
    let scan_interval = match raw.scan_interval.as_deref() {
        Some(v) => Some(
            parse_duration(v)
                .ok_or_else(|| anyhow::anyhow!("config error: invalid scan_interval {:?}", v))?,
        ),
        None => None,
    };
    Ok(Config {
        listen: raw.listen,
        auth: raw.auth.map(|a| AuthConfig {
            user: a.user,
            pass: a.pass,
        }),
        proxy: raw.proxy.filter(|p| !p.trim().is_empty()),
        upstream,
        scan_interval,
        max_requests: raw.max_requests,
        fail_on_upstream_error: raw.fail_on_upstream_error,
    })
}

pub fn data_file_path(config_path: &str) -> String {
    let p = std::path::Path::new(config_path);
    p.parent()
        .unwrap_or_else(|| std::path::Path::new("."))
        .join("data.yml")
        .to_string_lossy()
        .into_owned()
}

impl Capacity {
    pub fn available_bytes(&self) -> Option<i64> {
        match self {
            // 配置可能超过 i64::MAX（例如极大容量），饱和到 i64::MAX 而不是回绕成负数。
            Capacity::Limit { bytes } => Some(i64::try_from(*bytes).unwrap_or(i64::MAX)),
            Capacity::Ratio { .. } => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capacity_parse() {
        assert_eq!(
            parse_capacity("2T").unwrap(),
            Capacity::Limit {
                bytes: 2 * 1024 * 1024 * 1024 * 1024
            }
        );
        assert_eq!(
            parse_capacity("1.00").unwrap(),
            Capacity::Ratio { weight: 1.0 }
        );
        assert!(parse_capacity("0").is_err());
        assert!(parse_capacity("1X").is_err());
    }

    #[test]
    fn strict_and_validation() {
        let yaml = r#"
listen: 127.0.0.1:5245
auth:
  user: a
  pass: b
proxy: ''
scan_interval: 13d
upstream:
- id: 1
  url: http://127.0.0.1:5243
  capacity: 2T
- id: 2
  url: http://127.0.0.1:5244
  capacity: 1T
"#;
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), yaml).unwrap();
        let cfg = load(tmp.path().to_str().unwrap()).unwrap();
        assert_eq!(cfg.upstream.len(), 2);
        assert_eq!(cfg.scan_interval, Some(Duration::from_secs(13 * 86400)));

        let yaml = yaml.replace("listen:", "unknown: 1\nlisten:");
        std::fs::write(tmp.path(), yaml).unwrap();
        assert!(load(tmp.path().to_str().unwrap()).is_err());
    }

    #[test]
    fn default_scan_interval_is_thirteen_days() {
        // 省略 scan_interval 时使用质数天默认周期。
        let yaml = r#"
listen: 127.0.0.1:5245
upstream:
- id: 1
  url: http://127.0.0.1:5243
  capacity: 1T
"#;
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), yaml).unwrap();
        let cfg = load(tmp.path().to_str().unwrap()).unwrap();
        assert_eq!(cfg.scan_interval, Some(Duration::from_secs(13 * 86400)));
    }

    #[test]
    fn upstream_ids_accept_strings_and_reject_duplicates() {
        let yaml = r#"
listen: 127.0.0.1:5245
upstream:
- id: node-a
  url: http://127.0.0.1:5243
  capacity: 1T
- id: 2
  url: http://127.0.0.1:5244
  capacity: 1T
"#;
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), yaml).unwrap();
        let cfg = load(tmp.path().to_str().unwrap()).unwrap();
        assert_eq!(cfg.upstream[0].id.as_str(), "node-a");
        assert_eq!(cfg.upstream[1].id.as_str(), "2");

        let dup = yaml.replace("id: node-a", "id: 2");
        std::fs::write(tmp.path(), dup).unwrap();
        assert!(load(tmp.path().to_str().unwrap()).is_err());

        let empty = yaml.replace("id: node-a", "id: ''");
        std::fs::write(tmp.path(), empty).unwrap();
        assert!(load(tmp.path().to_str().unwrap()).is_err());
    }

    #[test]
    fn duration_overflow_returns_error_without_panic() {
        // 超出 Duration 上界的秒数必须返回 None（load 报配置错误），而不是 panic。
        assert!(parse_duration("9999999999999999d").is_none());
        assert!(parse_duration("999999999999999999999999999s").is_none());
        assert_eq!(parse_duration("30d"), Some(Duration::from_secs(30 * 86400)));

        let yaml = r#"
listen: 127.0.0.1:5245
scan_interval: 9999999999999999d
upstream:
- id: 1
  url: http://127.0.0.1:5243
  capacity: 1T
"#;
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), yaml).unwrap();
        assert!(load(tmp.path().to_str().unwrap()).is_err());
    }

    #[test]
    fn capacity_bytes_saturate_at_i64_max() {
        assert_eq!(
            Capacity::Limit { bytes: u64::MAX }.available_bytes(),
            Some(i64::MAX)
        );
        assert_eq!(
            Capacity::Limit {
                bytes: 2 * 1024 * 1024 * 1024 * 1024
            }
            .available_bytes(),
            Some(2 * 1024 * 1024 * 1024 * 1024)
        );
        assert_eq!(Capacity::Ratio { weight: 1.0 }.available_bytes(), None);
    }

    #[test]
    fn concurrency_and_max_requests_defaults() {
        // 省略时 max_requests=64、每个 upstream.concurrency=8。
        let yaml = r#"
listen: 127.0.0.1:5245
upstream:
- id: 1
  url: http://127.0.0.1:5243
  capacity: 1T
- id: 2
  url: http://127.0.0.1:5244
  capacity: 1T
"#;
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), yaml).unwrap();
        let cfg = load(tmp.path().to_str().unwrap()).unwrap();
        assert_eq!(cfg.max_requests, 64);
        assert!(cfg.upstream.iter().all(|u| u.concurrency == 8));
    }

    #[test]
    fn concurrency_and_max_requests_explicit_and_zero() {
        // 显式值按配置传递；0 表示不限。
        let yaml = r#"
listen: 127.0.0.1:5245
max_requests: 128
upstream:
- id: 1
  url: http://127.0.0.1:5243
  capacity: 1T
  concurrency: 16
- id: 2
  url: http://127.0.0.1:5244
  capacity: 1T
  concurrency: 0
"#;
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), yaml).unwrap();
        let cfg = load(tmp.path().to_str().unwrap()).unwrap();
        assert_eq!(cfg.max_requests, 128);
        assert_eq!(cfg.upstream[0].concurrency, 16);
        assert_eq!(cfg.upstream[1].concurrency, 0);

        let zero = r#"
listen: 127.0.0.1:5245
max_requests: 0
upstream:
- id: 1
  url: http://127.0.0.1:5243
  capacity: 1T
"#;
        std::fs::write(tmp.path(), zero).unwrap();
        let cfg = load(tmp.path().to_str().unwrap()).unwrap();
        assert_eq!(cfg.max_requests, 0);
        assert_eq!(cfg.upstream[0].concurrency, 8);
    }

    #[test]
    fn upstream_error_policy_defaults_to_fail_and_allows_partial() {
        let base = r#"
listen: 127.0.0.1:5245
upstream:
- id: 1
  url: http://127.0.0.1:5243
  capacity: 1T
"#;
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), base).unwrap();
        let cfg = load(tmp.path().to_str().unwrap()).unwrap();
        assert!(cfg.fail_on_upstream_error);

        let partial = format!("fail_on_upstream_error: false\n{base}");
        std::fs::write(tmp.path(), partial).unwrap();
        let cfg = load(tmp.path().to_str().unwrap()).unwrap();
        assert!(!cfg.fail_on_upstream_error);

        let fail = format!("fail_on_upstream_error: true\n{base}");
        std::fs::write(tmp.path(), fail).unwrap();
        let cfg = load(tmp.path().to_str().unwrap()).unwrap();
        assert!(cfg.fail_on_upstream_error);
    }

    #[test]
    fn mixed_capacity_rejected() {
        let yaml = r#"
listen: 127.0.0.1:5245
upstream:
- id: 1
  url: http://127.0.0.1:5243
  capacity: 2T
- id: 2
  url: http://127.0.0.1:5244
  capacity: 1.00
"#;
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), yaml).unwrap();
        assert!(load(tmp.path().to_str().unwrap()).is_err());
    }
}
