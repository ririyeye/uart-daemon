use std::io::{self, Read};
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender};
use std::time::Duration;

pub use serialport::COMPort as Port;
use serialport::SerialPort;

pub struct WakeRx(Receiver<()>);
pub struct WakeTx(SyncSender<()>);

pub fn wake_pair() -> io::Result<(WakeRx, WakeTx)> {
    let (tx, rx) = sync_channel(1);
    Ok((WakeRx(rx), WakeTx(tx)))
}

impl WakeTx {
    pub fn notify(&self) {
        let _ = self.0.try_send(());
    }
}

/// 同步 COM 句柄不能用 Unix poll。只读驱动已缓冲的字节；空闲时等唤醒，
/// 最多 10ms 后再检查 RX。发送/停止可立即唤醒，不依赖下一个 RX 字节。
pub fn read_or_wake(port: &mut Port, wake: &mut WakeRx, buf: &mut [u8]) -> io::Result<usize> {
    let available = port.bytes_to_read()? as usize;
    read_buffered_or_wait(port, available, wake, buf)
}

fn read_buffered_or_wait(
    port: &mut impl Read,
    available: usize,
    wake: &WakeRx,
    buf: &mut [u8],
) -> io::Result<usize> {
    if available > 0 {
        let available = available.min(buf.len());
        return match port.read(&mut buf[..available]) {
            Err(err) if err.kind() == io::ErrorKind::TimedOut => Ok(0),
            result => result,
        };
    }
    match wake.0.recv_timeout(Duration::from_millis(10)) {
        Ok(()) | Err(RecvTimeoutError::Timeout) => Ok(0),
        Err(RecvTimeoutError::Disconnected) => {
            Err(io::Error::new(io::ErrorKind::BrokenPipe, "唤醒通道已关闭"))
        }
    }
}

pub(super) fn format_open_error(device: &str, err: &serialport::Error) -> String {
    // serialport 将 Windows 的 FILE_NOT_FOUND 和 ACCESS_DENIED 都映射为 NoDevice。
    if err.kind == serialport::ErrorKind::NoDevice {
        format!("打开 {device} 失败，请检查串口是否存在或已被占用: {err}")
    } else {
        format!("打开 {device} 失败: {err}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_and_coalesced_wakes_do_not_consume_data() {
        let (rx, tx) = wake_pair().unwrap();
        let mut input = &[0, 0xff, 2][..];
        let mut buf = [0; 2];
        tx.notify();
        tx.notify();
        for _ in 0..2 {
            assert_eq!(
                read_buffered_or_wait(&mut input, 0, &rx, &mut buf).unwrap(),
                0
            );
        }
        assert_eq!(
            read_buffered_or_wait(&mut input, 3, &rx, &mut buf).unwrap(),
            2
        );
        assert_eq!(buf, [0, 0xff]);
        assert_eq!(input, &[2]);
    }
}
