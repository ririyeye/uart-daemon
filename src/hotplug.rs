//! 在列表变化时通知网页。Linux 还监听内核 uevent 以便立即刷新。

use std::time::Duration;

use tracing::{info, warn};

use crate::app::App;
use crate::ports::{self, PortInfo};

pub fn start(app: App) {
    let ports = ports::list_ports();
    log_list(&ports);
    if let Err(err) = std::thread::Builder::new()
        .name("uart-hotplug".into())
        .spawn(move || watch(app, ports))
    {
        warn!("启动串口热插拔监听失败: {err}");
    }
}

fn watch(app: App, mut previous: Vec<PortInfo>) {
    #[cfg(target_os = "linux")]
    let wait = linux::waiter();
    loop {
        #[cfg(target_os = "linux")]
        wait();
        #[cfg(not(target_os = "linux"))]
        std::thread::sleep(Duration::from_secs(1));
        let current = ports::list_ports();
        if current != previous {
            log_list(&current);
            app.note_ports_changed();
            previous = current;
        }
    }
}

fn log_list(ports: &[PortInfo]) {
    info!("串口列表: {}", ports::format_list(ports));
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use crate::ports::is_serial_name;
    use std::io;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    pub(super) fn waiter() -> impl Fn() {
        let socket = open_uevent_socket()
            .map_err(|err| {
                warn!("无法监听串口热插拔，改为每秒核对列表: {err}");
            })
            .ok();
        move || {
            if let Some(fd) = &socket {
                if wait_fd(fd.as_raw_fd(), 1000) && drain_uevents(fd.as_raw_fd()) {
                    std::thread::sleep(Duration::from_millis(200));
                    drain_uevents(fd.as_raw_fd());
                }
            } else {
                std::thread::sleep(Duration::from_secs(1));
            }
        }
    }

    fn open_uevent_socket() -> io::Result<OwnedFd> {
        let fd = unsafe {
            libc::socket(
                libc::AF_NETLINK,
                libc::SOCK_DGRAM | libc::SOCK_CLOEXEC,
                libc::NETLINK_KOBJECT_UEVENT,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        let mut addr: libc::sockaddr_nl = unsafe { std::mem::zeroed() };
        addr.nl_family = libc::AF_NETLINK as libc::sa_family_t;
        addr.nl_groups = 1;
        let rc = unsafe {
            libc::bind(
                fd.as_raw_fd(),
                &addr as *const libc::sockaddr_nl as *const libc::sockaddr,
                std::mem::size_of::<libc::sockaddr_nl>() as libc::socklen_t,
            )
        };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(fd)
    }

    fn wait_fd(fd: std::os::fd::RawFd, timeout_ms: i32) -> bool {
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        loop {
            let rc = unsafe { libc::poll(&mut pfd, 1, timeout_ms) };
            if rc < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                warn!("等待串口热插拔失败: {err}");
                return false;
            }
            return rc > 0;
        }
    }

    fn drain_uevents(fd: std::os::fd::RawFd) -> bool {
        let mut buf = [0u8; 8192];
        let mut saw = false;
        loop {
            let n = unsafe {
                libc::recv(
                    fd,
                    buf.as_mut_ptr() as *mut libc::c_void,
                    buf.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if n < 0 {
                break;
            }
            if n == 0 {
                break;
            }
            if let Some((action, name)) = parse_uevent(&buf[..n as usize]) {
                info!("串口热插拔 {action} {name}");
                saw = true;
            }
        }
        saw
    }

    pub(crate) fn parse_uevent(buf: &[u8]) -> Option<(String, String)> {
        let text = String::from_utf8_lossy(buf);
        let mut action = None;
        let mut subsystem = None;
        let mut devname = None;
        for part in text.split('\0') {
            let part = part.trim();
            if let Some((key, value)) = part.split_once('=') {
                match key {
                    "ACTION" => action = Some(value.to_string()),
                    "SUBSYSTEM" => subsystem = Some(value.to_string()),
                    "DEVNAME" => devname = Some(value.to_string()),
                    _ => {}
                }
            } else if let Some(name) = part.rsplit('/').next() {
                if is_serial_name(name) {
                    devname.get_or_insert_with(|| name.to_string());
                }
            }
        }
        if subsystem.as_deref() != Some("tty") {
            return None;
        }
        let action = action?;
        if !matches!(action.as_str(), "add" | "remove") {
            return None;
        }
        let name = devname?;
        let name = name.rsplit('/').next().unwrap_or(&name).to_string();
        if !is_serial_name(&name) {
            return None;
        }
        Some((action, name))
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn parses_tty_add_and_ignores_console() {
            let add = b"add@/devices/pci/tty/ttyUSB0\0ACTION=add\0DEVNAME=ttyUSB0\0SUBSYSTEM=tty\0";
            assert_eq!(parse_uevent(add), Some(("add".into(), "ttyUSB0".into())));
            let console =
                b"add@/devices/virtual/tty/tty0\0ACTION=add\0DEVNAME=tty0\0SUBSYSTEM=tty\0";
            assert_eq!(parse_uevent(console), None);
            let usb = b"add@/devices/usb\0ACTION=add\0DEVNAME=bus/usb/001/002\0SUBSYSTEM=usb\0";
            assert_eq!(parse_uevent(usb), None);
            let remove =
                b"remove@/devices/tty/ttyACM0\0ACTION=remove\0DEVNAME=ttyACM0\0SUBSYSTEM=tty\0";
            assert_eq!(
                parse_uevent(remove),
                Some(("remove".into(), "ttyACM0".into()))
            );
        }
    }
}
