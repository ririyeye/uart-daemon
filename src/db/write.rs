//! 会话、原始字节和文本行的写入。

use rusqlite::{params, Transaction};

use super::types::{Committed, LineRow, SessionRow};
use super::Db;
use crate::config::PortConfig;
use crate::linebuf::{Dir, FinishedLine};
use crate::timeutil::Stamp;

impl Db {
    pub fn insert_session(&self, cfg: &PortConfig, ts: Stamp) -> anyhow::Result<SessionRow> {
        let conn = self.writer();
        conn.execute(
            "INSERT INTO sessions (
                device, baud, data_bits, parity, stop_bits, flow, dtr, rts,
                started_wall_ns, started_mono_ns, rx_bytes, tx_bytes
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 0, 0)",
            params![
                cfg.device,
                cfg.baud as i64,
                cfg.data_bits as i64,
                cfg.parity,
                cfg.stop_bits,
                cfg.flow,
                cfg.dtr as i64,
                cfg.rts as i64,
                ts.wall_ns,
                ts.mono_ns,
            ],
        )?;
        let id = conn.last_insert_rowid();
        Ok(SessionRow {
            id,
            device: cfg.device.clone(),
            baud: cfg.baud as i64,
            data_bits: cfg.data_bits as i64,
            parity: cfg.parity.clone(),
            stop_bits: cfg.stop_bits.clone(),
            flow: cfg.flow.clone(),
            dtr: cfg.dtr,
            rts: cfg.rts,
            started_wall_ns: ts.wall_ns,
            started_mono_ns: ts.mono_ns,
            ended_wall_ns: None,
            ended_mono_ns: None,
            rx_bytes: 0,
            tx_bytes: 0,
        })
    }

    pub fn end_session(&self, id: i64, ts: Stamp) -> anyhow::Result<()> {
        self.writer().execute(
            "UPDATE sessions
             SET ended_wall_ns = ?1, ended_mono_ns = ?2
             WHERE id = ?3 AND ended_wall_ns IS NULL",
            params![ts.wall_ns, ts.mono_ns, id],
        )?;
        Ok(())
    }

    pub fn commit_chunk(
        &self,
        session_id: i64,
        dir: Dir,
        ts: Stamp,
        data: &[u8],
        source: Option<&str>,
        asm: &mut crate::linebuf::LineAssembler,
    ) -> anyhow::Result<Committed> {
        if data.is_empty() {
            anyhow::bail!("空数据不入库");
        }
        let mut conn = self.writer();
        // 原始字节之外，文本行还会再占一份差不多的空间。
        let incoming = (data.len() as u64).saturating_mul(2).saturating_add(8192);
        self.ensure_capacity(&mut conn, incoming)?;
        let tx = conn.transaction()?;
        tx.execute(
            "INSERT INTO chunks (session_id, dir, ts_wall_ns, ts_mono_ns, data, source)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                session_id,
                dir.as_i64(),
                ts.wall_ns,
                ts.mono_ns,
                data,
                source,
            ],
        )?;
        let chunk_id = tx.last_insert_rowid();
        let finished = asm.push_chunk(chunk_id, ts.wall_ns, ts.mono_ns, data);
        let mut lines = Vec::with_capacity(finished.len());
        for line in &finished {
            lines.push(insert_line(&tx, session_id, line)?);
        }
        match dir {
            Dir::Rx => {
                tx.execute(
                    "UPDATE sessions SET rx_bytes = rx_bytes + ?1 WHERE id = ?2",
                    params![data.len() as i64, session_id],
                )?;
            }
            Dir::Tx => {
                tx.execute(
                    "UPDATE sessions SET tx_bytes = tx_bytes + ?1 WHERE id = ?2",
                    params![data.len() as i64, session_id],
                )?;
            }
        }
        tx.commit()?;
        Ok(Committed { chunk_id, lines })
    }

    pub fn insert_lines(
        &self,
        session_id: i64,
        finished: &[FinishedLine],
    ) -> anyhow::Result<Vec<LineRow>> {
        if finished.is_empty() {
            return Ok(Vec::new());
        }
        let mut conn = self.writer();
        let incoming = finished
            .iter()
            .map(|line| line.text.len() as u64 + 128)
            .sum::<u64>()
            .saturating_add(4096);
        self.ensure_capacity(&mut conn, incoming)?;
        let tx = conn.transaction()?;
        let mut lines = Vec::with_capacity(finished.len());
        for line in finished {
            lines.push(insert_line(&tx, session_id, line)?);
        }
        tx.commit()?;
        Ok(lines)
    }
    pub fn save_last_port(&self, cfg: &PortConfig, ts: Stamp) -> anyhow::Result<()> {
        let mut conn = self.writer();
        let tx = conn.transaction()?;
        tx.execute("UPDATE saved_port SET is_last = 0 WHERE is_last != 0", [])?;
        tx.execute(
            "INSERT INTO saved_port (
                device, baud, data_bits, parity, stop_bits, flow, dtr, rts, is_last, updated_wall_ns
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1, ?9)
             ON CONFLICT(device) DO UPDATE SET
                baud = excluded.baud,
                data_bits = excluded.data_bits,
                parity = excluded.parity,
                stop_bits = excluded.stop_bits,
                flow = excluded.flow,
                dtr = excluded.dtr,
                rts = excluded.rts,
                is_last = 1,
                updated_wall_ns = excluded.updated_wall_ns",
            params![
                cfg.device,
                cfg.baud as i64,
                cfg.data_bits as i64,
                cfg.parity,
                cfg.stop_bits,
                cfg.flow,
                cfg.dtr as i64,
                cfg.rts as i64,
                ts.wall_ns,
            ],
        )?;
        tx.commit()?;
        Ok(())
    }
}

fn insert_line(
    tx: &Transaction<'_>,
    session_id: i64,
    line: &FinishedLine,
) -> anyhow::Result<LineRow> {
    tx.execute(
        "INSERT INTO lines (
            session_id, dir, start_wall_ns, end_wall_ns, start_mono_ns, end_mono_ns,
            start_chunk_id, end_chunk_id, start_off, end_off, break_chunk_id, break_off,
            broken, text
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
        params![
            session_id,
            line.dir.as_i64(),
            line.start_wall_ns,
            line.end_wall_ns,
            line.start_mono_ns,
            line.end_mono_ns,
            line.start_chunk_id,
            line.end_chunk_id,
            line.start_off,
            line.end_off,
            line.break_chunk_id,
            line.break_off,
            line.broken as i64,
            line.text,
        ],
    )?;
    Ok(LineRow {
        id: tx.last_insert_rowid(),
        session_id,
        dir: line.dir,
        text: line.text.clone(),
        start_wall_ns: line.start_wall_ns,
        end_wall_ns: line.end_wall_ns,
        start_mono_ns: line.start_mono_ns,
        end_mono_ns: line.end_mono_ns,
        start_chunk_id: line.start_chunk_id,
        end_chunk_id: line.end_chunk_id,
        start_off: line.start_off,
        end_off: line.end_off,
        break_chunk_id: line.break_chunk_id,
        break_off: line.break_off,
        broken: line.broken,
    })
}
