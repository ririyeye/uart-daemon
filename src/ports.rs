use std::collections::BTreeMap;
use std::fs;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PortInfo {
    /// 短名字，例如 `ttyACM0`。
    pub name: String,
    /// 打开串口用的路径，例如 `/dev/ttyACM0`。
    pub path: String,
    /// 下拉框里显示的文字。
    pub label: String,
}

/// 按真实设备节点去重。`/dev/serial/by-id/...` 只用来找到 `/dev/ttyACM0`，不单独占一项。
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

pub fn short_name(path: &str) -> String {
    let trimmed = path.trim_end_matches('/');
    let rest = trimmed.strip_prefix("/dev/").unwrap_or(trimmed);
    if rest.starts_with("pts/") {
        return rest.to_string();
    }
    rest.rsplit('/').next().unwrap_or(rest).to_string()
}

pub fn display_name(path: &str) -> String {
    match fs::canonicalize(path) {
        Ok(real) => short_name(&real.to_string_lossy()),
        Err(_) => short_name(path),
    }
}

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
    if !is_serial_name(&name) {
        return;
    }
    found.entry(path.clone()).or_insert_with(|| PortInfo {
        label: name.clone(),
        name,
        path,
    });
}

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
        for port in &ports {
            assert!(port.path.starts_with("/dev/"));
            assert!(!port.name.contains("by-id"), "{}", port.name);
            assert_eq!(port.label, port.name);
        }
    }

    #[test]
    fn short_name_drops_the_dev_prefix() {
        assert_eq!(short_name("/dev/ttyACM0"), "ttyACM0");
        assert_eq!(short_name("/dev/ttyUSB0"), "ttyUSB0");
        assert_eq!(short_name("/dev/pts/19"), "pts/19");
    }
}
