use std::collections::BTreeMap;
#[cfg(unix)]
use std::fs;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PortInfo {
    /// 短名字，例如 `ttyACM0` 或 `COM10`。
    pub name: String,
    /// 可直接交给 serialport 的设备名，例如 `/dev/ttyACM0` 或 `COM10`。
    pub path: String,
    /// 下拉框里显示的文字。
    pub label: String,
}

/// 按真实设备节点去重。`/dev/serial/by-id/...` 只用来找到 `/dev/ttyACM0`，不单独占一项。
#[cfg(target_os = "linux")]
pub fn list_ports() -> Vec<PortInfo> {
    let mut found = BTreeMap::new();
    if let Ok(entries) = fs::read_dir("/dev") {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if is_serial_name(&name) {
                remember(&mut found, format!("/dev/{name}"));
            }
        }
    }
    remember_aliases(&mut found, "/dev/serial/by-id");
    found.into_values().collect()
}

#[cfg(not(target_os = "linux"))]
pub fn list_ports() -> Vec<PortInfo> {
    let mut found = BTreeMap::new();
    for port in serialport::available_ports().unwrap_or_default() {
        remember(&mut found, normalize_device(&port.port_name));
    }
    found.into_values().collect()
}

/// Windows 命名空间前缀不是端口名的一部分；只识别完整的 COM + ASCII 数字。
#[cfg(windows)]
pub(crate) fn com_port_name(device: &str) -> Option<String> {
    let name = device.strip_prefix(r"\\.\").unwrap_or(device);
    let digits = name.get(3..)?;
    (name.get(..3)?.eq_ignore_ascii_case("COM")
        && !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit()))
    .then(|| name.to_ascii_uppercase())
}

pub fn normalize_device(device: &str) -> String {
    #[cfg(windows)]
    if let Some(name) = com_port_name(device) {
        return name;
    }
    device.to_owned()
}

/// Unix 上还要允许恢复未参与枚举的节点（例如 PTY）；不能用文件存在性判断 Windows COM。
pub fn is_present(device: &str) -> bool {
    #[cfg(windows)]
    {
        let name = normalize_device(device);
        list_ports().iter().any(|port| port.path == name)
    }
    #[cfg(not(windows))]
    {
        std::path::Path::new(device).exists()
    }
}

pub fn short_name(path: &str) -> String {
    #[cfg(windows)]
    if let Some(name) = com_port_name(path) {
        return name;
    }
    let trimmed = path.trim_end_matches('/');
    let rest = trimmed.strip_prefix("/dev/").unwrap_or(trimmed);
    if rest.starts_with("pts/") {
        return rest.to_string();
    }
    rest.rsplit('/').next().unwrap_or(rest).to_string()
}

pub(crate) fn resolved_device(path: &str) -> String {
    #[cfg(unix)]
    if let Ok(real) = fs::canonicalize(path) {
        return real.to_string_lossy().into_owned();
    }
    normalize_device(path)
}

pub fn display_name(path: &str) -> String {
    short_name(&resolved_device(path))
}

pub(crate) fn same_device(left: &str, right: &str) -> bool {
    if left == right {
        return true;
    }
    // 不要把从 Unix 库带来的 /dev/COM10 与本机的 COM10 当作同一台设备。
    #[cfg(windows)]
    match (com_port_name(left), com_port_name(right)) {
        (Some(a), Some(b)) => return a == b,
        (Some(_), None) | (None, Some(_)) => return false,
        (None, None) => {}
    }
    let left = display_name(left);
    !left.is_empty() && left == display_name(right)
}

#[cfg(target_os = "linux")]
pub fn is_serial_name(name: &str) -> bool {
    // 不扫 ttyS*：PC 上那一排 8250 节点大多没接线，会把 USB 串口淹没。
    const PREFIXES: &[&str] = &[
        "ttyUSB", "ttyACM", "ttyAMA", "ttyXRUSB", "ttyCH341", "ttyGS", "ttyHS", "ttyMSM", "ttyTHS",
        "ttyAS", "rfcomm",
    ];
    let base = name.rsplit('/').next().unwrap_or(name);
    PREFIXES.iter().any(|prefix| base.starts_with(prefix))
}

fn remember(found: &mut BTreeMap<String, PortInfo>, path: String) {
    let name = short_name(&path);
    #[cfg(target_os = "linux")]
    if !is_serial_name(&name) {
        return;
    }
    found.entry(path.clone()).or_insert_with(|| PortInfo {
        label: name.clone(),
        name,
        path,
    });
}

#[cfg(target_os = "linux")]
fn remember_aliases(found: &mut BTreeMap<String, PortInfo>, dir: &str) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(real) = fs::canonicalize(entry.path()) else {
            continue;
        };
        remember(found, real.to_string_lossy().into_owned());
    }
}

pub fn format_list(ports: &[PortInfo]) -> String {
    if ports.is_empty() {
        return "（无）".into();
    }
    ports
        .iter()
        .map(|port| port.name.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listing_ports_does_not_panic() {
        let ports = list_ports();
        assert!(ports.windows(2).all(|pair| pair[0].path < pair[1].path));
        for port in &ports {
            #[cfg(target_os = "linux")]
            {
                assert!(port.path.starts_with("/dev/"));
                assert!(is_serial_name(&port.name));
                assert!(!port.name.contains("by-id"), "{}", port.name);
            }
            assert_eq!(port.path, normalize_device(&port.path));
            assert_eq!(port.label, port.name);
        }
    }

    #[test]
    fn short_name_drops_the_dev_prefix() {
        assert_eq!(short_name("/dev/ttyACM0"), "ttyACM0");
        assert_eq!(short_name("/dev/ttyUSB0"), "ttyUSB0");
        assert_eq!(short_name("/dev/pts/19"), "pts/19");
    }

    #[cfg(windows)]
    #[test]
    fn windows_com_identity_is_limited_to_complete_port_names() {
        for alias in ["COM10", "cOm10", r"\\.\com10"] {
            assert_eq!(normalize_device(alias), "COM10");
            assert_eq!(display_name(alias), "COM10");
            assert!(same_device(alias, "COM10"));
        }
        for other in ["/dev/COM10", "/dev/ttyUSB0", "COM", "COM10x", "COM🦀"] {
            assert_eq!(normalize_device(other), other);
            assert!(!same_device(other, "COM10"));
        }
    }

    #[cfg(unix)]
    #[test]
    fn unix_device_paths_are_preserved() {
        for path in ["com10", r"\\.\COM10", "/dev/serial/by-id/adapter"] {
            assert_eq!(normalize_device(path), path);
        }
        assert!(is_present("/dev/null"));
    }
}
