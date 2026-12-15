use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

use crate::upstream_id::UpstreamId;

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct StorageStats {
    #[serde(default)]
    pub used_bytes: i64,
    #[serde(default)]
    pub file_count: i64,
    #[serde(default)]
    pub last_scan: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DataFile {
    #[serde(default = "one")]
    pub version: u32,
    #[serde(default)]
    pub storages: BTreeMap<UpstreamId, StorageStats>,
    /// 聚合路径 -> 自定义属性（PROPPATCH 持久化的 dead properties）。
    #[serde(default)]
    pub properties: BTreeMap<String, BTreeMap<String, String>>,
}

fn one() -> u32 {
    1
}

impl Default for DataFile {
    fn default() -> Self {
        Self {
            version: 1,
            storages: BTreeMap::new(),
            properties: BTreeMap::new(),
        }
    }
}

pub struct Stats {
    path: PathBuf,
    data: Mutex<DataFile>,
    scanning: Mutex<HashMap<UpstreamId, (i64, i64)>>,
    dirty: AtomicBool,
    changed: Notify,
    wake: Notify,
    stop: AtomicBool,
    version: AtomicU64,
    save_lock: tokio::sync::Mutex<()>,
}

/// 旧版本按本地名保存 dead properties；升级为 DAV 命名空间的 Clark 记法。
///
/// 升级只在内存里进行，随下一次写盘的快照一起落盘。
fn upgrade_property_keys(data: &mut DataFile) {
    for props in data.properties.values_mut() {
        if props.keys().all(|key| key.starts_with('{')) {
            continue;
        }
        let old = std::mem::take(props);
        for (key, value) in old {
            let key = if key.starts_with('{') {
                key
            } else {
                format!("{{{}}}{key}", crate::xml::DAV_NAMESPACE)
            };
            props.insert(key, value);
        }
    }
}

/// 属性路径 `path` 是否等于 `root`，或（`subtree` 为真时）位于其子树内。
///
/// 用 `/` 边界判断，避免 `/a` 误吞 `/ab` 的属性。
fn in_property_subtree(path: &str, root: &str, subtree: bool) -> bool {
    if path == root {
        return true;
    }
    if !subtree {
        return false;
    }
    if root == "/" {
        return true;
    }
    path.strip_prefix(root)
        .is_some_and(|rest| rest.starts_with('/'))
}

/// 把子树内路径的 key 从 `from` 重写到 `to`；`subtree` 为假时只重写根自身。
fn remap_property_path(path: &str, from: &str, to: &str, subtree: bool) -> Option<String> {
    if path == from {
        return Some(to.to_string());
    }
    if !subtree {
        return None;
    }
    let rest = if from == "/" {
        path
    } else {
        path.strip_prefix(from)?
    };
    Some(format!("{}{rest}", to.trim_end_matches('/')))
}

/// 原子落盘：写临时文件并 fsync 后再 rename，避免崩溃留下空文件。
fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    use std::io::Write;
    let tmp = path.with_extension("yml.tmp");
    let mut f = std::fs::File::create(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    drop(f);
    std::fs::rename(&tmp, path)?;
    // 目录 fsync：让 rename 本身也持久化（仅 unix 有该语义）。
    #[cfg(unix)]
    {
        if let Some(dir) = path.parent().and_then(|d| std::fs::File::open(d).ok()) {
            let _ = dir.sync_all();
        }
    }
    Ok(())
}

impl Stats {
    pub fn load(path: &str) -> Result<Self> {
        let data = if Path::new(path).exists() {
            let text = std::fs::read_to_string(path)
                .with_context(|| format!("failed to read data file {path}"))?;
            let mut parsed: DataFile = serde_yaml::from_str(&text)
                .with_context(|| format!("failed to parse data file {path}"))?;
            if parsed.version != 1 {
                return Err(anyhow::anyhow!(
                    "unsupported data.yml version: {}",
                    parsed.version
                ));
            }
            upgrade_property_keys(&mut parsed);
            parsed
        } else {
            DataFile::default()
        };
        Ok(Self {
            path: PathBuf::from(path),
            data: Mutex::new(data),
            scanning: Mutex::new(HashMap::new()),
            dirty: AtomicBool::new(false),
            changed: Notify::new(),
            wake: Notify::new(),
            stop: AtomicBool::new(false),
            version: AtomicU64::new(0),
            save_lock: tokio::sync::Mutex::new(()),
        })
    }

    pub fn spawn_saver(self: &Arc<Self>) {
        let this = Arc::clone(self);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(std::time::Duration::from_secs(3));
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = ticker.tick() => {}
                    _ = this.changed.notified() => {}
                    _ = this.wake.notified() => {}
                }
                // `notify_waiters` 可能落在两次等待之间而丢失，因此在每轮开头也检查停止标志。
                if this.stop.load(Ordering::Acquire) {
                    break;
                }
                if this.dirty.load(Ordering::Acquire)
                    && let Err(e) = this.save_now().await
                {
                    crate::logger::log(
                        crate::logger::Level::Error,
                        "Main",
                        &format!("failed to save stats: {e}"),
                    );
                }
            }
        });
    }

    pub async fn get(&self, id: &UpstreamId) -> Option<StorageStats> {
        self.data.lock().unwrap().storages.get(id).cloned()
    }

    fn mark_dirty(&self) {
        self.version.fetch_add(1, Ordering::Release);
        self.dirty.store(true, Ordering::Release);
        self.changed.notify_one();
    }

    #[allow(dead_code)]
    #[cfg(test)]
    pub async fn upsert(&self, id: &UpstreamId, stats: StorageStats) {
        self.data.lock().unwrap().storages.insert(id.clone(), stats);
        self.mark_dirty();
    }

    /// 在负载增量上叠加记账。
    ///
    /// 锁序固定为 `data -> scanning`：`data` 与扫描槽在同一临界区内更新，避免
    /// `finish_scan` 读到已被 `data` 计入但尚未进槽的增量（会被覆盖丢失）。
    pub async fn adjust(&self, id: &UpstreamId, used_delta: i64, count_delta: i64) {
        {
            let mut data = self.data.lock().unwrap();
            let e = data.storages.entry(id.clone()).or_default();
            e.used_bytes = e.used_bytes.saturating_add(used_delta).max(0);
            e.file_count = e.file_count.saturating_add(count_delta).max(0);
            if let Some(d) = self.scanning.lock().unwrap().get_mut(id) {
                d.0 = d.0.saturating_add(used_delta);
                d.1 = d.1.saturating_add(count_delta);
            }
        }
        self.mark_dirty();
    }

    /// 读取某个聚合路径上的全部 dead properties；key 为 Clark 记法的 `{ns}local`。
    pub fn properties_for(&self, path: &str) -> BTreeMap<String, String> {
        self.data
            .lock()
            .unwrap()
            .properties
            .get(path)
            .cloned()
            .unwrap_or_default()
    }

    /// 覆盖写入某个聚合路径的 dead properties；空集合删除该路径。
    pub async fn set_properties(&self, path: &str, props: BTreeMap<String, String>) {
        {
            let mut data = self.data.lock().unwrap();
            if props.is_empty() {
                data.properties.remove(path);
            } else {
                data.properties.insert(path.to_string(), props);
            }
        }
        self.mark_dirty();
    }

    /// MOVE 成功后：把 `from` 及其子树的属性迁到 `to`，并覆盖目标同范围的旧属性。
    ///
    /// 只在 MOVE 完全成功后调用，失败路径不会丢属性。
    pub async fn move_properties(&self, from: &str, to: &str) {
        self.transfer_properties(from, to, true, false);
    }

    /// COPY 成功后：把 `from` 的属性复制到 `to`（覆盖目标旧属性）。
    ///
    /// `subtree` 为 false（COPY `Depth: 0`）时只复制源根，目标的子成员属性不动。
    pub async fn copy_properties(&self, from: &str, to: &str, subtree: bool) {
        self.transfer_properties(from, to, subtree, true);
    }

    /// DELETE 成功后：删除该路径及其子树的属性。
    pub async fn remove_properties(&self, path: &str) {
        let mut data = self.data.lock().unwrap();
        let keys: Vec<String> = data
            .properties
            .keys()
            .filter(|key| in_property_subtree(key, path, true))
            .cloned()
            .collect();
        if keys.is_empty() {
            return;
        }
        for key in keys {
            data.properties.remove(&key);
        }
        drop(data);
        self.mark_dirty();
    }

    /// 迁移/复制实现：`keep_source` 为 false 时删除源属性（MOVE）。
    fn transfer_properties(&self, from: &str, to: &str, subtree: bool, keep_source: bool) {
        let mut data = self.data.lock().unwrap();
        let source: Vec<(String, BTreeMap<String, String>)> = data
            .properties
            .iter()
            .filter(|(key, _)| in_property_subtree(key, from, subtree))
            .map(|(key, props)| (key.clone(), props.clone()))
            .collect();
        let stale: Vec<String> = data
            .properties
            .keys()
            .filter(|key| in_property_subtree(key, to, subtree))
            .cloned()
            .collect();
        if source.is_empty() && stale.is_empty() {
            return;
        }
        if !keep_source {
            for (key, _) in &source {
                data.properties.remove(key);
            }
        }
        for key in &stale {
            data.properties.remove(key);
        }
        for (key, props) in source {
            if let Some(dest) = remap_property_path(&key, from, to, subtree) {
                data.properties.insert(dest, props);
            }
        }
        drop(data);
        self.mark_dirty();
    }

    pub async fn begin_scan(&self, id: &UpstreamId) {
        self.scanning.lock().unwrap().insert(id.clone(), (0, 0));
    }

    /// 用扫描结果覆盖该存储：`used/count` 加上扫描期间累积的增量。
    ///
    /// 锁序同为 `data -> scanning`：移除扫描槽与写入 `data` 在同一次持锁内完成，
    /// 保证扫描期间的 `adjust` 增量不会被丢弃或重复计入。
    pub async fn finish_scan(&self, id: &UpstreamId, used: i64, count: i64) {
        {
            let mut data = self.data.lock().unwrap();
            let delta = self.scanning.lock().unwrap().remove(id).unwrap_or((0, 0));
            let e = data.storages.entry(id.clone()).or_default();
            e.used_bytes = used.saturating_add(delta.0).max(0);
            e.file_count = count.saturating_add(delta.1).max(0);
            e.last_scan = Some(Utc::now());
        }
        self.mark_dirty();
        if let Err(e) = self.save_now().await {
            crate::logger::log(
                crate::logger::Level::Error,
                "Cluster",
                &format!("failed to save stats after scan of storage {id}: {e}"),
            );
        }
    }

    /// 中止扫描：丢弃该存储的 delta 槽，避免周期扫描被永久跳过。
    pub async fn cancel_scan(&self, id: &UpstreamId) {
        self.scanning.lock().unwrap().remove(id);
    }

    pub async fn is_scanning(&self, id: &UpstreamId) -> bool {
        self.scanning.lock().unwrap().contains_key(id)
    }

    pub async fn save_now(&self) -> Result<()> {
        // 串行化写盘：临时文件名固定，并发 rename 会互相覆盖。
        let _guard = self.save_lock.lock().await;
        // 写盘期间若有 adjust，version 会变化；此时重拍快照重写。先清 dirty 再校验
        // version：只要快照覆盖了当前 version，落盘内容与 dirty 状态就是一致的。
        for _ in 0..8 {
            let v = self.version.load(Ordering::Acquire);
            let snapshot = serde_yaml::to_string(&*self.data.lock().unwrap())?;
            atomic_write(&self.path, snapshot.as_bytes())?;
            // 只有快照覆盖的版本仍是当前版本时才清除 dirty；否则必须让下一轮
            // 继续保存，避免把并发 adjust 的增量误标为已落盘。
            if self.version.load(Ordering::Acquire) == v {
                self.dirty.store(false, Ordering::Release);
                return Ok(());
            }
        }
        // 持续冲突：保留 dirty，交给下一轮保存重试，避免长时间占用写盘路径。
        self.dirty.store(true, Ordering::Release);
        Ok(())
    }

    pub async fn shutdown(&self) {
        self.stop.store(true, Ordering::Release);
        self.wake.notify_waiters();
        if self.dirty.load(Ordering::Acquire)
            && let Err(e) = self.save_now().await
        {
            crate::logger::log(
                crate::logger::Level::Error,
                "Main",
                &format!("failed to flush stats on shutdown: {e}"),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 测试用 id 构造。
    fn id(raw: &str) -> UpstreamId {
        UpstreamId::new(raw).unwrap()
    }

    #[tokio::test]
    async fn load_missing_and_adjust() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.yml");
        let s = Stats::load(path.to_str().unwrap()).unwrap();
        s.adjust(&id("1"), 100, 2).await;
        assert_eq!(s.get(&id("1")).await.unwrap().used_bytes, 100);
        s.save_now().await.unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("used_bytes: 100"));
    }

    #[tokio::test]
    async fn loads_legacy_integer_keys() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.yml");
        std::fs::write(
            &path,
            "version: 1\nstorages:\n  1:\n    used_bytes: 7\n    file_count: 1\n",
        )
        .unwrap();
        let s = Stats::load(path.to_str().unwrap()).unwrap();
        assert_eq!(s.get(&id("1")).await.unwrap().used_bytes, 7);
        // 保存为字符串 key 后仍可被同一份数据读回。
        s.save_now().await.unwrap();
        let reloaded = Stats::load(path.to_str().unwrap()).unwrap();
        assert_eq!(reloaded.get(&id("1")).await.unwrap().used_bytes, 7);
    }

    #[test]
    fn rejects_legacy_data_format() {
        // go 版 data.yml 使用顶层 `upstreams`，静默当作空统计会丢用量并触发全量重扫。
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.yml");
        std::fs::write(&path, "version: 1\nupstreams:\n  1:\n    used: 5\n").unwrap();
        assert!(Stats::load(path.to_str().unwrap()).is_err());
    }

    #[tokio::test]
    async fn scan_delta() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.yml");
        let s = Stats::load(path.to_str().unwrap()).unwrap();
        s.upsert(
            &id("1"),
            StorageStats {
                used_bytes: 50,
                file_count: 1,
                last_scan: None,
            },
        )
        .await;
        s.begin_scan(&id("1")).await;
        s.adjust(&id("1"), 10, 1).await;
        s.finish_scan(&id("1"), 500, 10).await;
        let st = s.get(&id("1")).await.unwrap();
        assert_eq!(st.used_bytes, 510);
        assert_eq!(st.file_count, 11);
        assert!(st.last_scan.is_some());
    }

    #[tokio::test]
    async fn scan_delta_kept_when_adjusted_before_finish() {
        // 扫描期间（begin_scan 之后、finish_scan 之前）的 adjust 增量必须并入扫描结果。
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.yml");
        let s = Stats::load(path.to_str().unwrap()).unwrap();
        s.upsert(
            &id("1"),
            StorageStats {
                used_bytes: 100,
                file_count: 2,
                last_scan: None,
            },
        )
        .await;
        s.begin_scan(&id("1")).await;
        // 扫描期间新增两个文件、删除一个文件。
        s.adjust(&id("1"), 40, 2).await;
        s.adjust(&id("1"), -15, -1).await;
        s.finish_scan(&id("1"), 1000, 100).await;
        let st = s.get(&id("1")).await.unwrap();
        assert_eq!(st.used_bytes, 1025);
        assert_eq!(st.file_count, 101);
        assert!(st.last_scan.is_some());

        // 槽已移除：之后的 adjust 只写 data，不 panic 也不重复计入。
        s.adjust(&id("1"), 5, 1).await;
        let st = s.get(&id("1")).await.unwrap();
        assert_eq!(st.used_bytes, 1030);
        assert_eq!(st.file_count, 102);
        assert!(!s.is_scanning(&id("1")).await);

        // 重新扫描的槽从 (0,0) 起算，不继承上一轮残留。
        s.begin_scan(&id("1")).await;
        s.adjust(&id("1"), 7, 1).await;
        s.finish_scan(&id("1"), 2000, 200).await;
        let st = s.get(&id("1")).await.unwrap();
        assert_eq!(st.used_bytes, 2007);
        assert_eq!(st.file_count, 201);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_adjust_and_finish_scan_keep_all_deltas() {
        // adjust 与 finish_scan 并发：增量要么落在扫描槽内（并入扫描结果），要么在
        // finish_scan 之后追加到新基线，两种情况都只计一次，总数确定。
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.yml");
        let s = Arc::new(Stats::load(path.to_str().unwrap()).unwrap());
        s.begin_scan(&id("1")).await;

        let mut handles = Vec::new();
        for _ in 0..16 {
            let s = Arc::clone(&s);
            handles.push(tokio::spawn(async move { s.adjust(&id("1"), 2, 1).await }));
        }
        let finisher = {
            let s = Arc::clone(&s);
            tokio::spawn(async move { s.finish_scan(&id("1"), 0, 0).await })
        };
        for h in handles {
            h.await.unwrap();
        }
        finisher.await.unwrap();

        let st = s.get(&id("1")).await.unwrap();
        assert_eq!(st.used_bytes, 32);
        assert_eq!(st.file_count, 16);
        assert!(!s.is_scanning(&id("1")).await);

        s.save_now().await.unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("used_bytes: 32"), "{text}");
    }

    #[tokio::test]
    async fn save_now_survives_concurrent_adjust() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.yml");
        let s = Arc::new(Stats::load(path.to_str().unwrap()).unwrap());
        s.adjust(&id("1"), 10, 1).await;
        let writer = {
            let s = Arc::clone(&s);
            tokio::spawn(async move { s.save_now().await.unwrap() })
        };
        s.adjust(&id("1"), 5, 0).await;
        writer.await.unwrap();
        s.save_now().await.unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("used_bytes: 15"), "{text}");
    }

    #[tokio::test]
    async fn debounced_save_flushes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.yml");
        let s = Arc::new(Stats::load(path.to_str().unwrap()).unwrap());
        s.spawn_saver();
        s.adjust(&id("1"), 10, 1).await;
        tokio::time::sleep(std::time::Duration::from_millis(3200)).await;
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("used_bytes: 10"));
        s.adjust(&id("1"), 5, 0).await;
        s.shutdown().await;
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("used_bytes: 15"));
    }

    /// 测试用 dead properties：`{DAV:}x` -> value。
    fn dead(value: &str) -> BTreeMap<String, String> {
        BTreeMap::from([("{DAV:}x".to_string(), value.to_string())])
    }

    fn value_of(s: &Stats, path: &str) -> Option<String> {
        s.properties_for(path).get("{DAV:}x").cloned()
    }

    async fn temp_stats() -> (tempfile::TempDir, Stats) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.yml");
        let s = Stats::load(path.to_str().unwrap()).unwrap();
        (dir, s)
    }

    #[tokio::test]
    async fn properties_follow_move_copy_delete() {
        let (_dir, s) = temp_stats().await;
        s.set_properties("/src", dead("src-root")).await;
        s.set_properties("/src/child", dead("src-child")).await;
        s.set_properties("/srcfile", dead("sibling")).await;
        s.set_properties("/dst/child", dead("stale")).await;

        // MOVE：源根 + 子树迁到目标，目标旧属性被覆盖，同名前缀的兄弟路径不受影响。
        s.move_properties("/src", "/dst").await;
        assert_eq!(value_of(&s, "/src").as_deref(), None);
        assert_eq!(value_of(&s, "/src/child").as_deref(), None);
        assert_eq!(value_of(&s, "/dst").as_deref(), Some("src-root"));
        assert_eq!(value_of(&s, "/dst/child").as_deref(), Some("src-child"));
        assert_eq!(value_of(&s, "/srcfile").as_deref(), Some("sibling"));

        // COPY Depth:infinity 复制子树；Depth:0 只复制源根。
        s.copy_properties("/dst", "/copy", true).await;
        assert_eq!(value_of(&s, "/copy").as_deref(), Some("src-root"));
        assert_eq!(value_of(&s, "/copy/child").as_deref(), Some("src-child"));
        s.copy_properties("/dst", "/rootonly", false).await;
        assert_eq!(value_of(&s, "/rootonly").as_deref(), Some("src-root"));
        assert_eq!(value_of(&s, "/rootonly/child"), None);

        // 源仍在原处：COPY 不改源。
        assert_eq!(value_of(&s, "/dst").as_deref(), Some("src-root"));

        // DELETE：删除该路径及子树的属性，其它路径保留。
        s.remove_properties("/dst").await;
        assert_eq!(value_of(&s, "/dst"), None);
        assert_eq!(value_of(&s, "/dst/child"), None);
        assert_eq!(value_of(&s, "/copy/child").as_deref(), Some("src-child"));
    }

    #[tokio::test]
    async fn legacy_local_name_keys_upgrade_to_dav_clark() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.yml");
        std::fs::write(&path, "version: 1\nproperties:\n  /a:\n    custom: v\n").unwrap();
        let s = Stats::load(path.to_str().unwrap()).unwrap();
        assert_eq!(
            s.properties_for("/a").get("{DAV:}custom"),
            Some(&"v".to_string())
        );
    }
}
