use std::time::{SystemTime, UNIX_EPOCH};

/// 一次采集时刻。
///
/// `wall_ns` 是墙上时钟，给人看，也可能被 NTP 改掉。
/// `mono_ns` 是单调时钟，用来量两段数据的间隔。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stamp {
    pub wall_ns: i64,
    pub mono_ns: i64,
}

pub fn stamp() -> Stamp {
    Stamp {
        wall_ns: wall_now(),
        mono_ns: mono_now(),
    }
}

pub fn wall_now() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(dur) => dur.as_nanos().min(i64::MAX as u128) as i64,
        Err(_) => 0,
    }
}

#[cfg(unix)]
pub fn mono_now() -> i64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    if rc != 0 {
        return 0;
    }
    (ts.tv_sec as i64)
        .saturating_mul(1_000_000_000)
        .saturating_add(ts.tv_nsec as i64)
}

#[cfg(windows)]
pub fn mono_now() -> i64 {
    use std::sync::OnceLock;
    use windows_sys::Win32::System::Performance::{
        QueryPerformanceCounter, QueryPerformanceFrequency,
    };

    // 与 Unix CLOCK_MONOTONIC 一样，重启 daemon 不会重置时基。
    static HZ: OnceLock<i64> = OnceLock::new();
    let hz = *HZ.get_or_init(|| {
        let mut hz = 0;
        unsafe { QueryPerformanceFrequency(&mut hz) };
        hz
    });
    let mut ticks = 0;
    if hz <= 0 || unsafe { QueryPerformanceCounter(&mut ticks) } == 0 {
        return 0;
    }
    ((ticks as i128 * 1_000_000_000) / hz as i128).min(i64::MAX as i128) as i64
}

pub fn format_local_ns(ns: i64) -> String {
    let sec = ns.div_euclid(1_000_000_000);
    let nsec = ns.rem_euclid(1_000_000_000) as u32;
    match chrono::DateTime::<chrono::Utc>::from_timestamp(sec, nsec) {
        Some(dt) => dt
            .with_timezone(&chrono::Local)
            .format("%Y-%m-%d %H:%M:%S.%f")
            .to_string(),
        None => ns.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clocks_move_forward() {
        let a = stamp();
        let b = stamp();
        assert!(a.wall_ns > 1_000_000_000_000_000_000);
        assert!(a.mono_ns > 0);
        assert!(b.mono_ns >= a.mono_ns);
        assert!(b.wall_ns >= a.wall_ns);
    }
}
