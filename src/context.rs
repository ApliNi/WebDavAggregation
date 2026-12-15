use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use tokio::sync::Semaphore;

use crate::balance::Balancer;
use crate::config::Config;
use crate::dav::methods::Lock;
use crate::stats::Stats;
use crate::upstream::UpstreamClient;

pub struct AppContext {
    pub config: Arc<Config>,
    pub clients: Vec<Arc<UpstreamClient>>,
    pub stats: Arc<Stats>,
    pub balancer: Arc<Balancer>,
    pub locks: Arc<Mutex<HashMap<String, Vec<Lock>>>>,
    /// 聚合器同时处理的请求数上限；None 表示不限。
    pub request_limit: Option<Arc<Semaphore>>,
    /// 每个写入路径对应的互斥锁，避免同一路径的并发写相互覆盖。
    pub write_locks: Arc<tokio::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
    /// 无 Content-Length 的上传落盘目录（与 data.yml 同级的 `spool`）。
    pub spool_dir: PathBuf,
}
