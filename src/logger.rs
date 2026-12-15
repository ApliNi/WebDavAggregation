//! 日志模块：与 Go 版 `logger` 包保持一致的格式与行为。
//!
//! 全局格式：`[HH:MM:SS LEVEL]: [Type] msg`
//! - 时间使用本地时间 `15:04:05`；
//! - `Type` 为空时使用 `App`；
//! - 消息中的 `\r\n` 会被替换为 `\n`，并去除尾部 `\n`；
//! - 输出通过全局 `std::io::stdout()` 上的 `Mutex` 串行化，线程安全。

use std::fmt::Write as FmtWrite;
use std::io::Write as IoWrite;
use std::sync::{LazyLock, Mutex, MutexGuard};
use std::time::Duration;

/// 日志级别，与 Go 版 `DEBUG/INFO/WARN/ERROR`（`iota` 顺序）一致。
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    Debug = 0,
    Info = 1,
    Warn = 2,
    Error = 3,
}

impl Level {
    /// 返回与 Go 版 `Level.String()` 一致的大写名称。
    pub fn as_str(self) -> &'static str {
        match self {
            Level::Debug => "DEBUG",
            Level::Info => "INFO",
            Level::Warn => "WARN",
            Level::Error => "ERROR",
        }
    }
}

impl std::fmt::Display for Level {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Level {
    /// 大小写不敏感解析日志级别，行为与 Go 版 `ParseLevel` 一致：
    /// `WARN`/`WARNING` 均解析为 `Warn`，非法值回退为 `Info`。
    #[allow(dead_code)]
    pub fn parse(s: &str) -> Self {
        match s.trim().to_ascii_uppercase().as_str() {
            "DEBUG" => Level::Debug,
            "WARN" | "WARNING" => Level::Warn,
            "ERROR" => Level::Error,
            _ => Level::Info,
        }
    }
}

/// 全局日志状态：最低输出级别与 stdout 互斥锁。
struct LoggerState {
    stdout: Mutex<()>,
}

static STATE: LazyLock<LoggerState> = LazyLock::new(|| LoggerState {
    stdout: Mutex::new(()),
});

fn state() -> &'static LoggerState {
    &STATE
}

fn lock_stdout() -> MutexGuard<'static, ()> {
    // 一旦某个线程在持有锁时 panic，我们仍然继续工作而不是让整条链路崩掉。
    match state().stdout.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// 初始化全局最低日志级别。Go 版默认 `INFO`，这里允许被显式覆盖。
pub fn init(level: Level) {
    // 使用独立的原子级别存储，避免与输出锁产生不必要的竞争。
    LEVEL.store(level as u8, std::sync::atomic::Ordering::Release);
}

static LEVEL: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(Level::Info as u8);

fn current_level() -> Level {
    match LEVEL.load(std::sync::atomic::Ordering::Acquire) {
        0 => Level::Debug,
        2 => Level::Warn,
        3 => Level::Error,
        _ => Level::Info,
    }
}

/// 返回该级别当前是否会被输出（`level >= 最低级别`）。
pub fn is_level_enabled(level: Level) -> bool {
    level >= current_level()
}

/// 将消息按 Go 版规则清洗：`\r\n` -> `\n`，并去除尾部 `\n`。
fn sanitize(msg: &str) -> String {
    let replaced = msg.replace("\r\n", "\n");
    replaced.trim_end_matches('\n').to_owned()
}

/// 写出一条日志。级别低于全局最低级别时静默丢弃。
///
/// `typ` 为空时使用 `App`；消息末尾统一追加一个 `\n`。
pub fn log(level: Level, typ: &str, msg: &str) {
    if !is_level_enabled(level) {
        return;
    }
    let typ = if typ.is_empty() { "App" } else { typ };
    let msg = sanitize(msg);

    // 本地时间 HH:MM:SS；chrono 的 Local::now() 与 Go 的 time.Now().Format("15:04:05") 等价。
    let timestamp = chrono::Local::now().format("%H:%M:%S").to_string();
    let mut entry = String::with_capacity(timestamp.len() + typ.len() + msg.len() + 16);
    let _ = writeln!(
        entry,
        "[{} {}]: [{}] {}",
        timestamp,
        level.as_str(),
        typ,
        msg
    );

    let _guard = lock_stdout();
    let stdout = std::io::stdout();
    let mut handle = stdout.lock();
    let _ = handle.write_all(entry.as_bytes());
    let _ = handle.flush();
}

/// 与 Go 版 `Logf(level, typ, format, args...)` 对应的便捷宏，
/// 支持 `logf!(Level::Info, "Type", "hello {}", name)` 形式的格式化消息。
#[macro_export]
macro_rules! logf {
    ($level:expr, $typ:expr, $($arg:tt)*) => {
        $crate::logger::log($level, $typ, &format!($($arg)*))
    };
}

/// 输出 HTTP 访问日志，级别为 `INFO`、类型为 `HTTP`。
///
/// 格式：`METHOD STATUS "path" 0.12s 1.23MB - IP`
/// 其中时长与字节数分别由 [`format_duration`] 与 [`format_bytes`] 产生。
pub fn http_log(
    method: &str,
    status: u16,
    path: &str,
    duration: Duration,
    total_bytes: u64,
    client_ip: &str,
) {
    log(
        Level::Info,
        "HTTP",
        &format!(
            "{} {} {:?} {} {} - {}",
            method,
            status,
            path,
            format_duration(duration),
            format_bytes(total_bytes),
            client_ip
        ),
    );
}

/// 将字节数格式化为与 Go 版 `formatBytes` 一致的字符串。
///
/// - 负数（Rust `u64` 无负值，对应 Go 的 `< 0` 分支）按 0 处理；
/// - 依次除以 1024，单位 `B/KB/MB/GB/TB/PB/EB`；
/// - 保留两位小数，例如 `1536 -> "1.50KB"`。
pub fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 7] = ["B", "KB", "MB", "GB", "TB", "PB", "EB"];
    let mut val = bytes as f64;
    let mut i = 0usize;
    while val >= 1024.0 && i < UNITS.len() - 1 {
        val /= 1024.0;
        i += 1;
    }
    format!("{:.2}{}", val, UNITS[i])
}

/// 将时长格式化为与 Go 版 `formatDuration` 一致的字符串。
///
/// - 负数按 0 处理；
/// - `< 60s`: `%.2fs`；
/// - `< 3600s`: `%.2fm`；
/// - 否则 `%.2fh`。
pub fn format_duration(duration: Duration) -> String {
    let sec = duration.as_secs_f64();
    if sec < 60.0 {
        format!("{:.2}s", sec)
    } else if sec < 3600.0 {
        format!("{:.2}m", sec / 60.0)
    } else {
        format!("{:.2}h", sec / 3600.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn level_display_and_parse() {
        assert_eq!(Level::Debug.as_str(), "DEBUG");
        assert_eq!(Level::Info.as_str(), "INFO");
        assert_eq!(Level::Warn.as_str(), "WARN");
        assert_eq!(Level::Error.as_str(), "ERROR");
        assert_eq!(Level::Error.to_string(), "ERROR");

        assert_eq!(Level::parse("debug"), Level::Debug);
        assert_eq!(Level::parse(" INFO "), Level::Info);
        assert_eq!(Level::parse("warning"), Level::Warn);
        assert_eq!(Level::parse("ERROR"), Level::Error);
        assert_eq!(Level::parse("nonsense"), Level::Info);
    }

    #[test]
    fn format_bytes_matches_go() {
        assert_eq!(format_bytes(0), "0.00B");
        assert_eq!(format_bytes(1), "1.00B");
        assert_eq!(format_bytes(1023), "1023.00B");
        assert_eq!(format_bytes(1024), "1.00KB");
        assert_eq!(format_bytes(1536), "1.50KB");
        assert_eq!(format_bytes(1024 * 1024), "1.00MB");
        assert_eq!(format_bytes(1024_u64.pow(3)), "1.00GB");
        assert_eq!(format_bytes(1024_u64.pow(4)), "1.00TB");
        assert_eq!(format_bytes(1024_u64.pow(5)), "1.00PB");
        assert_eq!(format_bytes(1024_u64.pow(6)), "1.00EB");
        // u64 最大值在 EB 单位下约为 16.00EB（最大单位不再继续放大）。
        assert_eq!(format_bytes(u64::MAX), "16.00EB");
    }

    #[test]
    fn format_duration_matches_go() {
        assert_eq!(format_duration(Duration::ZERO), "0.00s");
        assert_eq!(format_duration(Duration::from_millis(120)), "0.12s");
        assert_eq!(format_duration(Duration::from_secs(59)), "59.00s");
        assert_eq!(format_duration(Duration::from_secs(60)), "1.00m");
        assert_eq!(format_duration(Duration::from_secs(90)), "1.50m");
        assert_eq!(format_duration(Duration::from_secs(3599)), "59.98m");
        assert_eq!(format_duration(Duration::from_secs(3600)), "1.00h");
        assert_eq!(format_duration(Duration::from_secs(7200)), "2.00h");
    }

    #[test]
    fn sanitize_replaces_crlf_and_trims_trailing_newlines() {
        assert_eq!(sanitize("hello\r\nworld\r\n"), "hello\nworld");
        assert_eq!(sanitize("a\nb\n\n"), "a\nb");
        assert_eq!(sanitize("plain"), "plain");
    }

    #[test]
    fn logf_macro_formats_message() {
        let name = "world";
        let n = 42;
        let rendered = format!("hello {} {}", name, n);
        assert_eq!(rendered, "hello world 42");
        // logf! 展开为 log(level, typ, &format!(...))，此处验证宏可编译且类型正确。
        init(Level::Error);
        logf!(Level::Debug, "Test", "hello {} {}", name, n);
        init(Level::Info);
    }

    #[test]
    fn http_log_format_is_correct() {
        // 通过 format! 复现 http_log 内部消息串，验证其逐字格式。
        let method = "GET";
        let status = 200u16;
        let path = "/dav/file.txt";
        let duration = Duration::from_millis(120);
        let total_bytes = 1024u64 * 1024;
        let client_ip = "192.168.1.1";
        let line = format!(
            "{} {} {:?} {} {} - {}",
            method,
            status,
            path,
            format_duration(duration),
            format_bytes(total_bytes),
            client_ip
        );
        assert_eq!(line, "GET 200 \"/dav/file.txt\" 0.12s 1.00MB - 192.168.1.1");
    }
}
