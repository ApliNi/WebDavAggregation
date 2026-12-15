//! 容量负载均衡与写入预留。
//!
//! `Balancer` 通过 `std::sync::Mutex` 实现严格的内部可变：所有方法都接收
//! `&self`，状态变更在锁内完成。调用方约定：
//! - `pick` 只做容量校验并预留 `size`（`reserved += size`），不修改 `used`；
//! - `release` 仅调整 balancer 内存计数，**不写 stats**，调用方负责通过
//!   `stats.adjust` 同步持久化层；
//! - `commit` / `rollback` 负责结算预留。

use std::collections::HashSet;
use std::sync::Mutex;

use thiserror::Error;

use crate::config::Capacity;
use crate::upstream_id::UpstreamId;

/// 容量不足错误，映射到 HTTP 507 Insufficient Storage。
#[derive(Debug, Error)]
pub enum BalanceError {
    #[error("insufficient storage")]
    InsufficientStorage,
}

/// 单个上游节点的容量计数。
#[derive(Clone, Debug)]
pub struct Node {
    pub id: UpstreamId,
    pub cap: Capacity,
    pub used: i64,
    pub reserved: i64,
}

impl Node {
    /// 有效占用 = used + reserved（均为非负，构造与更新时 clamp）。
    fn effective_used(&self) -> i64 {
        self.used.saturating_add(self.reserved)
    }

    /// 剩余可用空间：limit 模式为硬上限减去有效占用；ratio 模式无上限。
    fn available(&self) -> Option<i64> {
        match self.cap {
            Capacity::Limit { bytes } => {
                let cap = i64::try_from(bytes).unwrap_or(i64::MAX);
                Some((cap - self.effective_used()).max(0))
            }
            Capacity::Ratio { .. } => None,
        }
    }
}

/// 容量均衡器。所有操作通过 Mutex 内部可变。
pub struct Balancer {
    nodes: Mutex<Vec<Node>>,
}

impl Balancer {
    /// 从 `(id, used, capacity)` 列表构造均衡器。
    pub fn new(stats: &[(UpstreamId, i64, Capacity)]) -> Self {
        let mut nodes: Vec<Node> = stats
            .iter()
            .map(|(id, used, cap)| Node {
                id: id.clone(),
                cap: *cap,
                used: (*used).max(0),
                reserved: 0,
            })
            .collect();
        // 按 id 字典序升序，保证同分 tie-break 与稳定快照。
        nodes.sort_by(|a, b| a.id.cmp(&b.id));
        Self {
            nodes: Mutex::new(nodes),
        }
    }

    /// 选择一个节点并预留 `size`。
    ///
    /// - 新文件（`pin_id == None`）：在所有节点中选择最小
    ///   `(used + reserved + size) / weight`，同分取 id 字典序最小者；
    ///   limit 节点必须满足硬上限（有效占用 + size <= cap）。
    /// - 覆盖写（`pin_id == Some(id)`）：只考察指定节点；调用方应在调用前
    ///   通过 `release(old_id, old_size)` 扣除旧文件占用。
    /// - `size <= 0` 按 0 处理；负数 clamp 到 0。
    #[cfg(test)]
    pub fn pick(&self, size: i64, pin_id: Option<&UpstreamId>) -> Result<UpstreamId, BalanceError> {
        self.pick_from(size, pin_id, None)
    }

    /// 与 `pick` 相同，但新文件只在 `allowed` 集合内选择。
    /// 覆盖写（`pin_id`）也必须落在集合内，避免把文件写到父目录不存在的节点。
    pub fn pick_from(
        &self,
        size: i64,
        pin_id: Option<&UpstreamId>,
        allowed: Option<&HashSet<UpstreamId>>,
    ) -> Result<UpstreamId, BalanceError> {
        let size = size.max(0);
        let mut nodes = self.nodes.lock().unwrap();

        let chosen = match pin_id {
            Some(id) => nodes
                .iter_mut()
                .find(|n| &n.id == id && allowed.is_none_or(|set| set.contains(&n.id))),
            None => {
                let mut best: Option<(f64, usize)> = None;
                for (idx, node) in nodes.iter().enumerate() {
                    if allowed.is_some_and(|set| !set.contains(&node.id)) {
                        continue;
                    }
                    if !fits(node, size) {
                        continue;
                    }
                    let score = load_score(node, size);
                    let better = match best {
                        None => true,
                        Some((best_score, best_idx)) => {
                            (score, node.id.as_str()) < (best_score, nodes[best_idx].id.as_str())
                        }
                    };
                    if better {
                        best = Some((score, idx));
                    }
                }
                best.map(|(_, idx)| &mut nodes[idx])
            }
        };

        match chosen {
            Some(node) if fits(node, size) => {
                node.reserved = node.reserved.saturating_add(size).max(0);
                Ok(node.id.clone())
            }
            _ => Err(BalanceError::InsufficientStorage),
        }
    }

    /// 提交写入：释放预留并更新实际占用。
    ///
    /// `used = max(0, used - old_size) + written`，
    /// `reserved = max(0, reserved - written)`。
    ///
    /// `old_size` 的语义是“调用方**尚未**通过 `release` 扣除的旧文件尺寸”。若调用方
    /// 已经 `release(id, old_size)` 扣过旧占用（例如覆盖写先释放旧文件再选择节点），
    /// 这里必须传 0，否则同一份旧尺寸会被扣减两次。
    pub fn commit(&self, id: &UpstreamId, written: i64, old_size: i64) {
        let written = written.max(0);
        let old_size = old_size.max(0);
        if let Some(node) = self.nodes.lock().unwrap().iter_mut().find(|n| &n.id == id) {
            node.used = node
                .used
                .saturating_sub(old_size)
                .saturating_add(written)
                .max(0);
            node.reserved = node.reserved.saturating_sub(written).max(0);
        }
    }

    /// 回滚预留：`reserved = max(0, reserved - size)`。不改动 `used`。
    pub fn rollback(&self, id: &UpstreamId, size: i64) {
        let size = size.max(0);
        if let Some(node) = self.nodes.lock().unwrap().iter_mut().find(|n| &n.id == id) {
            node.reserved = node.reserved.saturating_sub(size).max(0);
        }
    }

    /// 释放已占用空间（例如删除文件）：`used = max(0, used - size)`。
    /// 仅调整内存计数，调用方负责同步持久化层 stats。
    pub fn release(&self, id: &UpstreamId, size: i64) {
        let size = size.max(0);
        if let Some(node) = self.nodes.lock().unwrap().iter_mut().find(|n| &n.id == id) {
            node.used = node.used.saturating_sub(size).max(0);
        }
    }

    /// 恢复先前释放的占用（PUT 覆盖写容量不足回滚）。
    pub fn add_used(&self, id: &UpstreamId, size: i64) {
        let size = size.max(0);
        if let Some(node) = self.nodes.lock().unwrap().iter_mut().find(|n| &n.id == id) {
            node.used = node.used.saturating_add(size).max(0);
        }
    }

    /// 返回所有节点的快照（按 id 字典序升序）。
    pub fn snapshot(&self) -> Vec<Node> {
        self.nodes.lock().unwrap().clone()
    }

    /// 用扫描结果覆盖节点 used（clamp 到 >= 0），保留 reserved。
    pub fn refresh(&self, id: &UpstreamId, used: i64) {
        if let Some(node) = self.nodes.lock().unwrap().iter_mut().find(|n| &n.id == id) {
            node.used = used.max(0);
        }
    }
}

/// limit 节点必须满足硬上限；ratio 节点无上限。
fn fits(node: &Node, size: i64) -> bool {
    match node.available() {
        Some(avail) => avail >= size,
        None => true,
    }
}

/// 新文件均衡分数：`(used + reserved + size) / weight`，weight <= 0 视为 1。
fn load_score(node: &Node, size: i64) -> f64 {
    let weight = match node.cap {
        Capacity::Ratio { weight } if weight.is_finite() && weight > 0.0 => weight,
        _ => 1.0,
    };
    let used = node.effective_used().saturating_add(size).max(0) as f64;
    (used / weight).max(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 测试用 id 构造。
    fn id(raw: &str) -> UpstreamId {
        UpstreamId::new(raw).unwrap()
    }

    fn two_limit_nodes() -> Balancer {
        Balancer::new(&[
            (id("1"), 0, Capacity::Limit { bytes: 1000 }),
            (id("2"), 0, Capacity::Limit { bytes: 1000 }),
        ])
    }

    #[test]
    fn new_file_balances_and_reserves() {
        let b = two_limit_nodes();
        assert_eq!(b.pick(100, None).unwrap().as_str(), "1");
        let s = b.snapshot();
        // 节点 1 预留 100
        assert_eq!(s[0].reserved, 100);
        // 下一次应选择节点 2（节点 1 已预留，分数更高）
        assert_eq!(b.pick(100, None).unwrap().as_str(), "2");
        let s = b.snapshot();
        assert_eq!(s[0].reserved, 100);
        assert_eq!(s[1].reserved, 100);
        // 再选回到节点 1（两者分数相同，tie-break 取字典序小 id）
        assert_eq!(b.pick(100, None).unwrap().as_str(), "1");
        let s = b.snapshot();
        assert_eq!(s[0].reserved, 200);
    }

    #[test]
    fn tie_break_uses_lexical_order() {
        // 字典序下 "10" < "9"；构造相同分数验证 tie-break。
        let b = Balancer::new(&[
            (id("9"), 0, Capacity::Ratio { weight: 1.0 }),
            (id("10"), 0, Capacity::Ratio { weight: 1.0 }),
        ]);
        assert_eq!(b.pick(0, None).unwrap().as_str(), "10");
    }

    #[test]
    fn limit_hard_cap_enforced() {
        let b = Balancer::new(&[(id("1"), 900, Capacity::Limit { bytes: 1000 })]);
        assert_eq!(b.pick(100, None).unwrap().as_str(), "1");
        assert!(matches!(
            b.pick(1, None),
            Err(BalanceError::InsufficientStorage)
        ));
    }

    #[test]
    fn ratio_has_no_hard_cap() {
        let b = Balancer::new(&[(id("1"), 0, Capacity::Ratio { weight: 1.0 })]);
        // 远超任何合理上限的 size；ratio 不设硬上限。
        assert_eq!(b.pick(i64::MAX / 4, None).unwrap().as_str(), "1");
        assert_eq!(b.snapshot()[0].reserved, i64::MAX / 4);
    }

    #[test]
    fn pin_respects_released_old_size() {
        let b = Balancer::new(&[
            (id("1"), 900, Capacity::Limit { bytes: 1000 }),
            (id("2"), 0, Capacity::Ratio { weight: 1.0 }),
        ]);
        // 覆盖写：旧文件 800B 占用，调用方先 release 再 pin。
        b.release(&id("1"), 800);
        assert_eq!(b.snapshot()[0].used, 100);
        assert_eq!(b.pick(900, Some(&id("1"))).unwrap().as_str(), "1");
        // 再次无足够空间（预留 900 已占满）
        assert!(matches!(
            b.pick(1, Some(&id("1"))),
            Err(BalanceError::InsufficientStorage)
        ));
        // pin 到不存在的节点返回错误
        assert!(matches!(
            b.pick(1, Some(&id("999"))),
            Err(BalanceError::InsufficientStorage)
        ));
    }

    #[test]
    fn commit_changes_selection() {
        let b = two_limit_nodes();
        // 预留 100 在节点 1
        assert_eq!(b.pick(100, None).unwrap().as_str(), "1");
        // 提交 100：used=100, reserved=0
        b.commit(&id("1"), 100, 0);
        let s = b.snapshot();
        assert_eq!(s[0].used, 100);
        assert_eq!(s[0].reserved, 0);
        // 节点 2 分数 0 更低，被选中
        assert_eq!(b.pick(100, None).unwrap().as_str(), "2");
    }

    #[test]
    fn commit_with_old_size_credits_back() {
        let b = Balancer::new(&[(id("1"), 500, Capacity::Limit { bytes: 1000 })]);
        b.pick(200, None).unwrap(); // reserved=200
        b.commit(&id("1"), 300, 400); // used = 500-400+300=400, reserved = 0
        let s = b.snapshot();
        assert_eq!(s[0].used, 400);
        assert_eq!(s[0].reserved, 0);
        // 负数 clamp 到 0
        b.commit(&id("1"), -100, 0);
        assert_eq!(b.snapshot()[0].used, 400);
    }

    #[test]
    fn commit_after_release_does_not_double_deduct() {
        // 覆盖写：调用方先 release 旧文件，再用 commit(written, 0) 结算。
        let b = Balancer::new(&[(id("1"), 500, Capacity::Limit { bytes: 1000 })]);
        b.release(&id("1"), 500);
        assert_eq!(b.snapshot()[0].used, 0);
        assert_eq!(b.pick(300, None).unwrap().as_str(), "1");
        b.commit(&id("1"), 300, 0);
        let s = b.snapshot();
        // 旧尺寸已由 release 扣过，commit 传 0 时不得二次扣减。
        assert_eq!(s[0].used, 300);
        assert_eq!(s[0].reserved, 0);
    }

    #[test]
    fn rollback_and_release_change_selection() {
        let b = two_limit_nodes();
        assert_eq!(b.pick(900, None).unwrap().as_str(), "1");
        // 回滚预留后节点 1 分数回 0，tie-break 取字典序小 id（仍为 1，验证 reserved 变化）
        b.rollback(&id("1"), 900);
        assert_eq!(b.snapshot()[0].reserved, 0);
        // 现在选 800，节点 1 分数更低
        assert_eq!(b.pick(800, None).unwrap().as_str(), "1");
        // 提交后节点 1 used=800；释放 800 后 tie-break 再次选节点 1
        b.commit(&id("1"), 800, 0);
        b.release(&id("1"), 800);
        assert_eq!(b.snapshot()[0].used, 0);
        assert_eq!(b.pick(100, None).unwrap().as_str(), "1");
    }

    #[test]
    fn rollback_and_release_clamp_negatives() {
        let b = Balancer::new(&[(id("1"), 50, Capacity::Limit { bytes: 1000 })]);
        b.pick(100, None).unwrap();
        b.rollback(&id("1"), 1000);
        assert_eq!(b.snapshot()[0].reserved, 0);
        b.release(&id("1"), 1000);
        assert_eq!(b.snapshot()[0].used, 0);
        b.release(&id("1"), -5);
        b.rollback(&id("1"), -5);
        assert_eq!(b.snapshot()[0].used, 0);
        assert_eq!(b.snapshot()[0].reserved, 0);
    }

    #[test]
    fn tie_break_prefers_smaller_id() {
        // 输入顺序故意乱序，构造与快照都应排序
        let b = Balancer::new(&[
            (id("5"), 0, Capacity::Ratio { weight: 1.0 }),
            (id("1"), 0, Capacity::Ratio { weight: 1.0 }),
            (id("3"), 0, Capacity::Ratio { weight: 1.0 }),
        ]);
        assert_eq!(b.pick(10, None).unwrap().as_str(), "1");
        assert_eq!(b.snapshot()[0].id.as_str(), "1");
        // 提交后所有节点 used=0/tie；再次选择字典序最小的未被预留节点
        b.commit(&id("1"), 10, 0);
        assert_eq!(b.pick(10, None).unwrap().as_str(), "3");
    }

    #[test]
    fn ratio_weight_balances_proportionally() {
        let b = Balancer::new(&[
            (id("1"), 0, Capacity::Ratio { weight: 2.0 }),
            (id("2"), 0, Capacity::Ratio { weight: 1.0 }),
        ]);
        assert_eq!(b.pick(10, None).unwrap().as_str(), "1"); // tie 取字典序小 id
        b.commit(&id("1"), 10, 0); // load: n1=(10+10)/2=10, n2=(0+10)/1=10 → tie 取 id=1
        assert_eq!(b.pick(10, None).unwrap().as_str(), "1");
        b.commit(&id("1"), 10, 0); // n1 used=20, load=(20+10)/2=15; n2 load=(0+10)/1=10
        assert_eq!(b.pick(10, None).unwrap().as_str(), "2"); // n2 load 更低
    }

    #[test]
    fn refresh_overwrites_used_preserving_reserved() {
        let b = two_limit_nodes();
        b.pick(100, None).unwrap(); // node1 reserved=100
        b.refresh(&id("1"), 300);
        b.refresh(&id("1"), -5); // clamp 到 0
        let s = b.snapshot();
        assert_eq!(s[0].used, 0);
        assert_eq!(s[0].reserved, 100);
    }

    #[test]
    fn negative_used_and_size_clamped() {
        let b = Balancer::new(&[(id("1"), -100, Capacity::Limit { bytes: 1000 })]);
        assert_eq!(b.snapshot()[0].used, 0);
        assert_eq!(b.pick(-50, None).unwrap().as_str(), "1");
        assert_eq!(b.snapshot()[0].reserved, 0);
    }
}
