//! 行记录、分页窗口和查询上限。

use crate::config::PortConfig;
use crate::linebuf::Dir;

pub(in crate::db) const CHUNK_COLS: &str =
    "id, session_id, dir, ts_wall_ns, ts_mono_ns, data, source";
pub(in crate::db) const LINE_COLS: &str =
    "id, session_id, dir, start_wall_ns, end_wall_ns, start_mono_ns, end_mono_ns, \
     start_chunk_id, end_chunk_id, start_off, end_off, break_chunk_id, break_off, broken, text";
pub(in crate::db) const SESSION_COLS: &str =
    "id, device, baud, data_bits, parity, stop_bits, flow, dtr, rts, \
     started_wall_ns, started_mono_ns, ended_wall_ns, ended_mono_ns, rx_bytes, tx_bytes";

pub const DEFAULT_TAIL_BYTES: usize = 256 * 1024;
pub const MAX_TAIL_BYTES: usize = 2 * 1024 * 1024;
pub const TAIL_LINES: usize = 800;
/// 打开页面时先拿这么多行更早的文本，翻页也按这个大小。
pub const HISTORY_LINES: usize = 200;

/// 数据库文件、WAL、共享内存加在一起的默认上限。可用启动参数改掉。
pub const MAX_DB_BYTES: u64 = 4 * 1024 * 1024 * 1024;
/// 默认上限下，触顶之后一次删掉的最早原始字节。留出一段空页，避免每写一条就删一次。
pub const PRUNE_BYTES: u64 = 500 * 1024 * 1024;

/// 上限改了之后，按默认的 4GB / 500MB 比例算出一次删除量。
pub fn prune_bytes_for(max_bytes: u64) -> u64 {
    const MIN_PRUNE: u64 = 16 * 1024;
    let scaled = ((max_bytes as u128) * (PRUNE_BYTES as u128) / (MAX_DB_BYTES as u128)) as u64;
    scaled
        .max(MIN_PRUNE)
        .min(max_bytes.saturating_sub(1))
        .max(1)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionRow {
    pub id: i64,
    pub device: String,
    pub baud: i64,
    pub data_bits: i64,
    pub parity: String,
    pub stop_bits: String,
    pub flow: String,
    pub dtr: bool,
    pub rts: bool,
    pub started_wall_ns: i64,
    pub started_mono_ns: i64,
    pub ended_wall_ns: Option<i64>,
    pub ended_mono_ns: Option<i64>,
    pub rx_bytes: i64,
    pub tx_bytes: i64,
}

impl SessionRow {
    pub fn frame(&self) -> String {
        frame_label(self.data_bits, &self.parity, &self.stop_bits)
    }
}

pub fn frame_label(data_bits: i64, parity: &str, stop_bits: &str) -> String {
    let parity = match parity {
        "none" => "N",
        "odd" => "O",
        "even" => "E",
        other => other,
    };
    format!("{data_bits}{parity}{stop_bits}")
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkRow {
    pub id: i64,
    pub session_id: i64,
    pub dir: Dir,
    pub ts_wall_ns: i64,
    pub ts_mono_ns: i64,
    pub data: Vec<u8>,
    pub source: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LineRow {
    pub id: i64,
    pub session_id: i64,
    pub dir: Dir,
    pub text: String,
    pub start_wall_ns: i64,
    pub end_wall_ns: i64,
    pub start_mono_ns: i64,
    pub end_mono_ns: i64,
    pub start_chunk_id: i64,
    pub end_chunk_id: i64,
    pub start_off: i64,
    pub end_off: i64,
    pub break_chunk_id: Option<i64>,
    pub break_off: Option<i64>,
    pub broken: bool,
}

pub struct Committed {
    pub chunk_id: i64,
    pub lines: Vec<LineRow>,
}

pub struct ChunkWindow {
    pub chunks: Vec<ChunkRow>,
    pub base_offset: u64,
    pub truncated: bool,
    pub has_newer: bool,
}

pub fn clamp_tail_bytes(n: Option<usize>) -> usize {
    match n {
        None | Some(0) => DEFAULT_TAIL_BYTES,
        Some(n) => n.min(MAX_TAIL_BYTES),
    }
}

/// 用行上的偏移把原始字节切回来。`chunks` 需要包含这一行覆盖的全部分片。
#[allow(dead_code)]
pub fn reconstruct_line(chunks: &[ChunkRow], line: &LineRow) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut saw_start = false;
    let mut saw_end = false;
    for chunk in chunks {
        if chunk.session_id != line.session_id {
            continue;
        }
        if chunk.id < line.start_chunk_id || chunk.id > line.end_chunk_id {
            continue;
        }
        let start = if chunk.id == line.start_chunk_id {
            line.start_off
        } else {
            0
        };
        let end = if chunk.id == line.end_chunk_id {
            line.end_off
        } else {
            chunk.data.len() as i64
        };
        if start < 0 || end < start || end as usize > chunk.data.len() {
            return None;
        }
        out.extend_from_slice(&chunk.data[start as usize..end as usize]);
        if chunk.id == line.start_chunk_id {
            saw_start = true;
        }
        if chunk.id == line.end_chunk_id {
            saw_end = true;
        }
    }
    if saw_start && saw_end {
        Some(out)
    } else {
        None
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SavedPort {
    pub device: String,
    pub baud: u32,
    pub data_bits: u8,
    pub parity: String,
    pub stop_bits: String,
    pub flow: String,
    pub dtr: bool,
    pub rts: bool,
}

impl SavedPort {
    pub fn to_config(&self) -> PortConfig {
        PortConfig {
            device: self.device.clone(),
            baud: self.baud,
            data_bits: self.data_bits,
            parity: self.parity.clone(),
            stop_bits: self.stop_bits.clone(),
            flow: self.flow.clone(),
            dtr: self.dtr,
            rts: self.rts,
            exclusive: true,
        }
    }
}

pub struct HistoryPage {
    pub lines: Vec<LineRow>,
    pub has_more: bool,
}

pub struct SeekPage {
    pub lines: Vec<LineRow>,
    pub has_older: bool,
    pub has_newer: bool,
}

pub(in crate::db) enum SkipAnchor {
    Start,
    After(i64),
    Empty,
}
