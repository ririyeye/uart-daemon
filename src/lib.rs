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

    /// 启动后立即打开的串口。不填就等网页或 API
    #[arg(long)]
    device: Option<String>,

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
    let db = Arc::new(Db::open(&db_path)?);
    let app = App::new(db);

    if let Some(device) = cli.device.clone() {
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
    } else if let Some(saved) = app.db().load_last_port()? {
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
    } else {
        println!("串口         未打开，在网页里选择");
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
        "数据库       {}（上限 4GB，超出后从最早的记录删除约 500MB）",
        db_path.display()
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
            let _ = tokio::task::spawn_blocking(move || shutting_down.close()).await;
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
