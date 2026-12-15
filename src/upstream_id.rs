//! 上游唯一标识：非空、无空白的字符串，兼作 `data.yml` 的 map key。
//!
//! 配置中的 `id` 既可写字符串（`node-a`），也可写整数（`1`，兼容旧配置，
//! 按 `"1"` 处理）。同一配置内重复的 id 在 `config::load` 中拒绝。
//! 比较遵循字典序：winner 的 tie-break、"id 小者优先"与日志输出都按同一
//! 字符串语义进行。

use std::fmt;
use std::sync::Arc;

use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// 上游唯一标识。
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UpstreamId(Arc<str>);

impl UpstreamId {
    /// 校验并构造：去除首尾空白后必须非空，且内部不含空白或控制字符。
    pub fn new(raw: &str) -> Result<Self, String> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("id must not be empty".into());
        }
        if let Some(c) = trimmed
            .chars()
            .find(|c| c.is_whitespace() || c.is_control())
        {
            return Err(format!(
                "id {trimmed:?} must not contain whitespace or control characters ({c:?})"
            ));
        }
        Ok(Self(Arc::from(trimmed)))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for UpstreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Serialize for UpstreamId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for UpstreamId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct IdVisitor;

        impl<'de> Visitor<'de> for IdVisitor {
            type Value = UpstreamId;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a non-empty identifier string or positive integer")
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                UpstreamId::new(v).map_err(E::custom)
            }

            fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
                UpstreamId::new(&v).map_err(E::custom)
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
                if v <= 0 {
                    return Err(E::custom(format!("id must be positive: {v}")));
                }
                UpstreamId::new(&v.to_string()).map_err(E::custom)
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
                if v == 0 {
                    return Err(E::custom("id must be positive: 0"));
                }
                UpstreamId::new(&v.to_string()).map_err(E::custom)
            }
        }

        deserializer.deserialize_any(IdVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid() {
        assert!(UpstreamId::new("").is_err());
        assert!(UpstreamId::new("   ").is_err());
        assert!(UpstreamId::new("a b").is_err());
        assert!(UpstreamId::new("a\nb").is_err());
    }

    #[test]
    fn trims_and_orders() {
        let a = UpstreamId::new("  node-a ").unwrap();
        assert_eq!(a.as_str(), "node-a");
        assert!(UpstreamId::new("a").unwrap() < UpstreamId::new("b").unwrap());
    }

    #[test]
    fn deserializes_string_and_integer() {
        let s: UpstreamId = serde_yaml::from_str("node-1").unwrap();
        assert_eq!(s.as_str(), "node-1");
        let n: UpstreamId = serde_yaml::from_str("42").unwrap();
        assert_eq!(n.as_str(), "42");
        assert!(serde_yaml::from_str::<UpstreamId>("0").is_err());
        assert!(serde_yaml::from_str::<UpstreamId>("a b").is_err());
    }
}
