use std::collections::BTreeMap;
use std::fs;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PortInfo {
    pub path: String,
    pub label: String,
}

pub fn list_ports() -> Vec<PortInfo> {
    let mut found = BTreeMap::new();
    add_aliases(&mut found, "/dev/serial/by-id");
    if let Ok(entries) = fs::read_dir("/dev") {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if !is_serial_name(&name) {
                continue;
            }
            let path = format!("/dev/{name}");
            found.entry(path.clone()).or_insert(PortInfo {
                label: path.clone(),
                path,
            });
        }
    }
    found.into_values().collect()
}

fn add_aliases(found: &mut BTreeMap<String, PortInfo>, dir: &str) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let alias = entry.path();
        let Some(name) = alias.file_name().map(|n| n.to_string_lossy().into_owned()) else {
            continue;
        };
        let real = fs::canonicalize(&alias)
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|_| alias.display().to_string());
        let path = alias.display().to_string();
        found.insert(
            path.clone(),
            PortInfo {
                path,
                label: format!("{name}  ({real})"),
            },
        );
    }
}

fn is_serial_name(name: &str) -> bool {
    // 不扫 ttyS*：PC 上那一排 8250 节点大多没接线，会把 USB 串口淹没。
    // 要用时直接把 /dev/ttyS0 这类路径填进输入框。
    const PREFIXES: &[&str] = &[
        "ttyUSB", "ttyACM", "ttyAMA", "ttyXRUSB", "ttyCH341", "ttyGS", "ttyHS", "ttyMSM", "ttyTHS",
        "ttyAS", "rfcomm",
    ];
    PREFIXES.iter().any(|prefix| name.starts_with(prefix))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listing_ports_does_not_panic() {
        let _ = list_ports();
    }
}
