//! 串口平台层。采集线程独占 Port；其他线程只通知它有写请求或需要停止。

use std::time::Duration;

use serialport::{DataBits, FlowControl, Parity, SerialPort, StopBits};
use tracing::debug;

use crate::config::PortConfig;

#[cfg(unix)]
mod unix;
#[cfg(unix)]
pub use unix::*;
#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub use windows::*;

pub fn open_port(cfg: &PortConfig) -> Result<Port, String> {
    // serialport 在 Windows 使用 CreateFileW。除了标准 COM 名，只接受系统枚举出的串口，
    // 不把 API 提交的任意文件、UNC 路径或其他设备句柄当串口打开。
    #[cfg(windows)]
    if crate::ports::com_port_name(&cfg.device).is_none() && !crate::ports::is_present(&cfg.device)
    {
        return Err(format!("不是本机串口: {}", cfg.device));
    }
    let data_bits = match cfg.data_bits {
        5 => DataBits::Five,
        6 => DataBits::Six,
        7 => DataBits::Seven,
        _ => DataBits::Eight,
    };
    let parity = match cfg.parity.as_str() {
        "odd" => Parity::Odd,
        "even" => Parity::Even,
        _ => Parity::None,
    };
    let stop_bits = if cfg.stop_bits == "2" {
        StopBits::Two
    } else {
        StopBits::One
    };
    let flow = match cfg.flow.as_str() {
        "hardware" => FlowControl::Hardware,
        "software" => FlowControl::Software,
        _ => FlowControl::None,
    };
    let builder = serialport::new(&cfg.device, cfg.baud)
        .data_bits(data_bits)
        .parity(parity)
        .stop_bits(stop_bits)
        .flow_control(flow)
        .timeout(Duration::from_millis(400))
        .dtr_on_open(cfg.dtr);
    #[cfg(unix)]
    let builder = builder.exclusive(cfg.exclusive);
    let mut port = builder
        .open_native()
        .map_err(|err| format_open_error(&cfg.device, &err))?;
    if let Err(err) = port.write_data_terminal_ready(cfg.dtr) {
        debug!(device = %cfg.device, "设置 DTR 失败: {err}");
    }
    if let Err(err) = port.write_request_to_send(cfg.rts) {
        debug!(device = %cfg.device, "设置 RTS 失败: {err}");
    }
    Ok(port)
}
