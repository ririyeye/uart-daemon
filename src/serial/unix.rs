use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;

pub use serialport::TTYPort as Port;

pub struct WakeRx(UnixStream);
pub struct WakeTx(UnixStream);

pub fn wake_pair() -> io::Result<(WakeRx, WakeTx)> {
    let (rx, tx) = UnixStream::pair()?;
    tx.set_nonblocking(true)?;
    Ok((WakeRx(rx), WakeTx(tx)))
}

impl WakeTx {
    pub fn notify(&self) {
        // WouldBlock 表示已有未消费的通知，无需再写。
        let _ = (&self.0).write_all(&[1]);
    }
}

/// 等待可读或唤醒。Ok(0) 只表示返回主循环；设备 EOF 是错误。
pub fn read_or_wake(port: &mut Port, wake: &mut WakeRx, buf: &mut [u8]) -> io::Result<usize> {
    let pollfd = |fd| libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    let mut fds = [pollfd(port.as_raw_fd()), pollfd(wake.0.as_raw_fd())];
    if unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as _, -1) } < 0 {
        return Err(io::Error::last_os_error());
    }
    if fds[1].revents & libc::POLLIN != 0 {
        wake.0.read(&mut [0; 256])?;
    }
    // POLLIN 和 HUP 可能同时到达，先取出设备断开前的最后一批字节。
    if fds[0].revents & libc::POLLIN != 0 {
        let n = unsafe { libc::read(port.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
        return match n {
            -1 => Err(io::Error::last_os_error()),
            0 => Err(io::Error::new(io::ErrorKind::UnexpectedEof, "串口已关闭")),
            _ => Ok(n as usize),
        };
    }
    if fds[0].revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0 {
        return Err(io::Error::new(io::ErrorKind::BrokenPipe, "串口断开"));
    }
    if fds[1].revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0 {
        return Err(io::Error::new(io::ErrorKind::BrokenPipe, "唤醒通道已关闭"));
    }
    Ok(0)
}

pub(super) fn format_open_error(device: &str, err: &serialport::Error) -> String {
    let detail = &err.description;
    let kind = detail.to_lowercase();
    if kind.contains("permission") || kind.contains("denied") || kind.contains("eacces") {
        format!("打开 {device} 失败，权限不足（检查设备权限或串口用户组）: {detail}")
    } else if kind.contains("no such") || kind.contains("not found") || kind.contains("enoent") {
        format!("打开 {device} 失败，设备不存在: {detail}")
    } else if kind.contains("busy") || kind.contains("ebusy") {
        format!("打开 {device} 失败，设备正被占用: {detail}")
    } else {
        format!("打开 {device} 失败: {detail}")
    }
}
