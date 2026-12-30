//! 串口采集 daemon。
//!
//! 原始字节按一次读/写记入 SQLite，并带墙上时钟和单调时钟。
//! 文本行是指向这些字节的索引。网页终端只是其中一种看法。

mod app;
mod bus;
mod capture;
mod config;
mod db;
mod hotplug;
mod http;
mod linebuf;
mod ports;
mod serial;
mod timeutil;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;
use clap::Parser;

use crate::app::App;
use crate::config::PortConfig;
use crate::db::Db;

#[derive(Parser, Debug)]
#[command(
    name = "uart-daemon",
    version,
    about = "独占串口，按时间写入 SQLite，并提供网页终端"
)]
struct Cli {
    /// 监听地址
    #[arg(long, default_value = "127.0.0.1:48710")]
    listen: String,

    /// SQLite 路径
    #[arg(long, default_value = "uart-data/uart.db")]
    db: PathBuf,

    /// 数据库文件加上 WAL 的大小上限。超出后从最早的记录删除一段
    #[arg(long, default_value = "4G", value_parser = parse_db_max, value_name = "SIZE")]
    db_max: u64,

    /// 启动后立即打开的串口，可重复传入多个。不填就尝试恢复上次打开的串口
    #[arg(long)]
    device: Vec<String>,

    #[arg(long, default_value_t = 115200)]
    baud: u32,

    #[arg(long, default_value_t = 8)]
    data_bits: u8,

    /// none、odd、even
    #[arg(long, default_value = "none")]
    parity: String,

    /// 1 或 2
    #[arg(long, default_value = "1")]
    stop_bits: String,

    /// none、hardware、software
    #[arg(long, default_value = "none")]
    flow: String,

    /// 打开后拉高 DTR。默认拉低，避免部分板卡复位
    #[arg(long)]
    dtr: bool,

    /// 打开后拉高 RTS。默认拉低
    #[arg(long)]
    rts: bool,

    /// 不独占串口（仅 Unix；Windows COM 口始终独占）
    #[arg(long)]
    shared: bool,
}

pub fn serve() -> anyhow::Result<()> {
    let cli = Cli::parse();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("创建运行时失败")?;
    runtime.block_on(serve_async(cli))
}

async fn serve_async(cli: Cli) -> anyhow::Result<()> {
    let db_path = if cli.db.is_absolute() {
        cli.db.clone()
    } else {
        std::env::current_dir()?.join(&cli.db)
    };
    let db = Arc::new(Db::open_max(&db_path, cli.db_max)?);
    let app = App::new(db);

    if !cli.device.is_empty() {
        for device in cli.device.clone() {
            let cfg = PortConfig {
                device,
                baud: cli.baud,
                data_bits: cli.data_bits,
                parity: cli.parity.clone(),
                stop_bits: cli.stop_bits.clone(),
                flow: cli.flow.clone(),
                dtr: cli.dtr,
                rts: cli.rts,
                exclusive: !cli.shared,
            };
            let session = app.open(cfg).map_err(anyhow::Error::msg)?;
            println!(
                "串口         {} @ {} {}",
                session.device,
                session.baud,
                session.frame()
            );
        }
    } else {
        let saved_ports = app.db().load_active_ports()?;
        if saved_ports.is_empty() {
            println!("串口         未打开，在网页里选择");
        } else {
            for saved in saved_ports {
                if ports::is_present(&saved.device) {
                    match app.open(saved.to_config()) {
                        Ok(session) => println!(
                            "串口         恢复 {} @ {} {}",
                            session.device,
                            session.baud,
                            session.frame()
                        ),
                        Err(err) => println!("串口         上次的 {} 打不开: {err}", saved.device),
                    }
                } else {
                    println!("串口         上次的 {} 不在，等网页里再选", saved.device);
                }
            }
        }
    }

    let addr: SocketAddr = cli
        .listen
        .parse()
        .context("监听地址无效，例如 127.0.0.1:48710")?;
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("监听 {addr} 失败"))?;
    let bound = listener.local_addr()?;
    println!("uart-daemon  http://{bound}/");
    println!(
        "数据库       {}（上限 {}，超出后从最早的记录删除约 {}）",
        db_path.display(),
        format_bytes(app.db().max_bytes()),
        format_bytes(app.db().prune_bytes())
    );
    if !bound.ip().is_loopback() {
        println!("警告         监听地址不是本机回环，服务没有鉴权，同网段可以读写串口");
    }
    hotplug::start(app.clone());

    let shutting_down = app.clone();
    axum::serve(listener, http::router(app))
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            println!("正在关闭…");
            let _ = tokio::task::spawn_blocking(move || shutting_down.shutdown()).await;
        })
        .await?;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("安装 SIGTERM 处理失败");
        tokio::select! {
            _ = ctrl_c => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    ctrl_c.await;
}

const MIN_DB_BYTES: u64 = 64 * 1024;

fn parse_db_max(raw: &str) -> Result<u64, String> {
    let bytes = parse_byte_size(raw)?;
    if bytes < MIN_DB_BYTES {
        return Err("数据库上限至少为 64KB".into());
    }
    Ok(bytes)
}

fn parse_byte_size(raw: &str) -> Result<u64, String> {
    let text = raw.trim();
    if text.is_empty() {
        return Err("大小不能为空".into());
    }
    let upper = text.to_ascii_uppercase();
    let (digits, mul) = split_size_unit(&upper).ok_or_else(|| format!("无法识别大小: {raw}"))?;
    let digits = digits.trim();
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("无法识别大小: {raw}"));
    }
    let value: u64 = digits.parse().map_err(|_| format!("大小超出范围: {raw}"))?;
    value
        .checked_mul(mul)
        .ok_or_else(|| format!("大小超出范围: {raw}"))
}

fn split_size_unit(upper: &str) -> Option<(&str, u64)> {
    const UNITS: &[(&str, u64)] = &[
        ("GIB", 1024 * 1024 * 1024),
        ("MIB", 1024 * 1024),
        ("KIB", 1024),
        ("GB", 1024 * 1024 * 1024),
        ("MB", 1024 * 1024),
        ("KB", 1024),
        ("G", 1024 * 1024 * 1024),
        ("M", 1024 * 1024),
        ("K", 1024),
        ("B", 1),
    ];
    for (suffix, mul) in UNITS {
        if let Some(digits) = upper.strip_suffix(suffix) {
            return Some((digits, *mul));
        }
    }
    Some((upper, 1))
}

fn format_bytes(n: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = 1024 * 1024;
    const GB: u64 = 1024 * 1024 * 1024;
    if n >= GB && n % GB == 0 {
        format!("{}GB", n / GB)
    } else if n >= MB && n % MB == 0 {
        format!("{}MB", n / MB)
    } else if n >= KB && n % KB == 0 {
        format!("{}KB", n / KB)
    } else {
        format!("{n}B")
    }
}

#[cfg(test)]
mod cli_tests {
    use super::*;
    use crate::db::{prune_bytes_for, MAX_DB_BYTES, PRUNE_BYTES};

    #[test]
    fn db_max_defaults_to_4g() {
        let cli = Cli::try_parse_from(["uart-daemon"]).unwrap();
        assert_eq!(cli.db_max, MAX_DB_BYTES);
        assert_eq!(prune_bytes_for(cli.db_max), PRUNE_BYTES);
    }

    #[test]
    fn db_max_accepts_human_sizes() {
        let cli = Cli::try_parse_from(["uart-daemon", "--db-max", "8G"]).unwrap();
        assert_eq!(cli.db_max, 8 * 1024 * 1024 * 1024);
        let cli = Cli::try_parse_from(["uart-daemon", "--db-max", "512MB"]).unwrap();
        assert_eq!(cli.db_max, 512 * 1024 * 1024);
        assert_eq!(parse_byte_size("64kb").unwrap(), 64 * 1024);
        assert_eq!(parse_byte_size("1048576").unwrap(), 1_048_576);
    }

    #[test]
    fn db_max_rejects_too_small_or_invalid() {
        assert!(parse_db_max("32K").is_err());
        assert!(parse_db_max("4GB extra").is_err());
        assert!(Cli::try_parse_from(["uart-daemon", "--db-max", "nope"]).is_err());
    }

    #[test]
    fn cli_accepts_multiple_devices() {
        let cli = Cli::try_parse_from([
            "uart-daemon",
            "--device",
            "/dev/ttyUSB0",
            "--device",
            "/dev/ttyUSB1",
        ])
        .unwrap();
        assert_eq!(cli.device, vec!["/dev/ttyUSB0", "/dev/ttyUSB1"]);
    }
}
