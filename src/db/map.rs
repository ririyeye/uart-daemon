//! 把 SQLite 行映射成内存结构。

use super::types::{ChunkRow, LineRow, SavedPort, SessionRow};
use crate::linebuf::Dir;

pub(in crate::db) fn map_saved_port(row: &rusqlite::Row<'_>) -> rusqlite::Result<SavedPort> {
    Ok(SavedPort {
        device: crate::ports::normalize_device(row.get_ref(0)?.as_str()?),
        baud: row.get::<_, i64>(1)? as u32,
        data_bits: row.get::<_, i64>(2)? as u8,
        parity: row.get(3)?,
        stop_bits: row.get(4)?,
        flow: row.get(5)?,
        dtr: row.get::<_, i64>(6)? != 0,
        rts: row.get::<_, i64>(7)? != 0,
    })
}

pub(in crate::db) fn map_session(row: &rusqlite::Row<'_>) -> rusqlite::Result<SessionRow> {
    Ok(SessionRow {
        id: row.get(0)?,
        device: crate::ports::normalize_device(row.get_ref(1)?.as_str()?),
        baud: row.get(2)?,
        data_bits: row.get(3)?,
        parity: row.get(4)?,
        stop_bits: row.get(5)?,
        flow: row.get(6)?,
        dtr: row.get::<_, i64>(7)? != 0,
        rts: row.get::<_, i64>(8)? != 0,
        started_wall_ns: row.get(9)?,
        started_mono_ns: row.get(10)?,
        ended_wall_ns: row.get(11)?,
        ended_mono_ns: row.get(12)?,
        rx_bytes: row.get(13)?,
        tx_bytes: row.get(14)?,
    })
}

pub(in crate::db) fn map_chunk(row: &rusqlite::Row<'_>) -> rusqlite::Result<ChunkRow> {
    Ok(ChunkRow {
        id: row.get(0)?,
        session_id: row.get(1)?,
        dir: Dir::from_i64(row.get(2)?),
        ts_wall_ns: row.get(3)?,
        ts_mono_ns: row.get(4)?,
        data: row.get(5)?,
        source: row.get(6)?,
    })
}

pub(in crate::db) fn map_line(row: &rusqlite::Row<'_>) -> rusqlite::Result<LineRow> {
    Ok(LineRow {
        id: row.get(0)?,
        session_id: row.get(1)?,
        dir: Dir::from_i64(row.get(2)?),
        start_wall_ns: row.get(3)?,
        end_wall_ns: row.get(4)?,
        start_mono_ns: row.get(5)?,
        end_mono_ns: row.get(6)?,
        start_chunk_id: row.get(7)?,
        end_chunk_id: row.get(8)?,
        start_off: row.get(9)?,
        end_off: row.get(10)?,
        break_chunk_id: row.get(11)?,
        break_off: row.get(12)?,
        broken: row.get::<_, i64>(13)? != 0,
        text: row.get(14)?,
    })
}
