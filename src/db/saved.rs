//! 读取记住的串口参数。

use rusqlite::OptionalExtension;

use super::map::map_saved_port;
use super::types::SavedPort;
use super::Db;

impl Db {
    pub fn load_last_port(&self) -> anyhow::Result<Option<SavedPort>> {
        let conn = self.reader();
        conn.query_row(
            "SELECT device, baud, data_bits, parity, stop_bits, flow, dtr, rts
             FROM saved_port WHERE is_last = 1",
            [],
            map_saved_port,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn load_active_ports(&self) -> anyhow::Result<Vec<SavedPort>> {
        let conn = self.reader();
        let mut stmt = conn.prepare(
            "SELECT device, baud, data_bits, parity, stop_bits, flow, dtr, rts
             FROM saved_port WHERE active != 0
             ORDER BY is_last ASC, updated_wall_ns ASC",
        )?;
        let rows = stmt.query_map([], map_saved_port)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    pub fn list_saved_ports(&self) -> anyhow::Result<Vec<SavedPort>> {
        let conn = self.reader();
        let mut stmt = conn.prepare(
            "SELECT device, baud, data_bits, parity, stop_bits, flow, dtr, rts FROM saved_port
             ORDER BY is_last DESC, updated_wall_ns DESC",
        )?;
        let rows = stmt.query_map([], map_saved_port)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }
}
