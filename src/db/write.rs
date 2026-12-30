//! 会话、原始字节和文本行的写入。

use rusqlite::{params, Statement, Transaction};

use super::types::{Committed, LineRow, SessionRow};
use super::Db;
use crate::config::PortConfig;
use crate::linebuf::{Dir, FinishedLine, LineAssembler};
use crate::timeutil::Stamp;

pub struct PendingChunk<'a> {
    pub dir: Dir,
    pub ts: Stamp,
    pub data: &'a [u8],
    pub source: Option<&'a str>,
}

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

    #[allow(dead_code)]
    pub fn commit_chunk(
        &self,
        session_id: i64,
        dir: Dir,
        ts: Stamp,
        data: &[u8],
        source: Option<&str>,
        asm: &mut LineAssembler,
    ) -> anyhow::Result<Committed> {
        if data.is_empty() {
            anyhow::bail!("空数据不入库");
        }
        let mut dummy = LineAssembler::new(match dir {
            Dir::Rx => Dir::Tx,
            Dir::Tx => Dir::Rx,
        });
        let chunk = PendingChunk {
            dir,
            ts,
            data,
            source,
        };
        let mut committed = match dir {
            Dir::Rx => self.commit_chunks(session_id, &[chunk], asm, &mut dummy)?,
            Dir::Tx => self.commit_chunks(session_id, &[chunk], &mut dummy, asm)?,
        };
        Ok(committed.pop().expect("single chunk committed"))
    }

    pub fn commit_chunks(
        &self,
        session_id: i64,
        batch: &[PendingChunk<'_>],
        rx_asm: &mut LineAssembler,
        tx_asm: &mut LineAssembler,
    ) -> anyhow::Result<Vec<Committed>> {
        if batch.is_empty() {
            return Ok(Vec::new());
        }
        for item in batch {
            if item.data.is_empty() {
                anyhow::bail!("空数据不入库");
            }
        }
        let mut conn = self.writer();
        // 原始字节之外，文本行还会再占一份差不多的空间。
        let payload: u64 = batch
            .iter()
            .fold(0u64, |acc, item| acc.saturating_add(item.data.len() as u64));
        let incoming = payload
            .saturating_mul(2)
            .saturating_add((batch.len() as u64).saturating_mul(256))
            .saturating_add(8192);
        self.ensure_capacity(&mut conn, incoming)?;
        // 先在副本上切行，事务回滚时行拼接状态不会被污染。
        let mut next_rx = rx_asm.clone();
        let mut next_tx = tx_asm.clone();
        let tx = conn.transaction()?;
        let mut out = Vec::with_capacity(batch.len());
        let mut rx_added = 0i64;
        let mut tx_added = 0i64;
        {
            let mut chunk_stmt = tx.prepare_cached(
                "INSERT INTO chunks (session_id, dir, ts_wall_ns, ts_mono_ns, data, source)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )?;
            let mut line_stmt = tx.prepare_cached(INSERT_LINE_SQL)?;
            for item in batch {
                chunk_stmt.execute(params![
                    session_id,
                    item.dir.as_i64(),
                    item.ts.wall_ns,
                    item.ts.mono_ns,
                    item.data,
                    item.source,
                ])?;
                let chunk_id = tx.last_insert_rowid();
                let asm = match item.dir {
                    Dir::Rx => {
                        rx_added += item.data.len() as i64;
                        &mut next_rx
                    }
                    Dir::Tx => {
                        tx_added += item.data.len() as i64;
                        &mut next_tx
                    }
                };
                let finished =
                    asm.push_chunk(chunk_id, item.ts.wall_ns, item.ts.mono_ns, item.data);
                let mut lines = Vec::with_capacity(finished.len());
                for line in &finished {
                    lines.push(insert_line_stmt(&tx, &mut line_stmt, session_id, line)?);
                }
                out.push(Committed { chunk_id, lines });
            }
        }
        if rx_added > 0 || tx_added > 0 {
            tx.execute(
                "UPDATE sessions
                 SET rx_bytes = rx_bytes + ?1, tx_bytes = tx_bytes + ?2
                 WHERE id = ?3",
                params![rx_added, tx_added, session_id],
            )?;
        }
        tx.commit()?;
        *rx_asm = next_rx;
        *tx_asm = next_tx;
        Ok(out)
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
                device, baud, data_bits, parity, stop_bits, flow, dtr, rts, is_last, active, updated_wall_ns
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1, 1, ?9)
             ON CONFLICT(device) DO UPDATE SET
                baud = excluded.baud,
                data_bits = excluded.data_bits,
                parity = excluded.parity,
                stop_bits = excluded.stop_bits,
                flow = excluded.flow,
                dtr = excluded.dtr,
                rts = excluded.rts,
                is_last = 1,
                active = 1,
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

    pub fn mark_port_closed(&self, device: &str) -> anyhow::Result<()> {
        let mut conn = self.writer();
        let active_devices: Vec<String> = {
            let mut stmt = conn.prepare("SELECT device FROM saved_port WHERE active != 0")?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            rows.collect::<Result<Vec<_>, _>>()?
        };
        let tx = conn.transaction()?;
        for saved in active_devices {
            if crate::ports::same_device(&saved, device) {
                tx.execute(
                    "UPDATE saved_port SET active = 0 WHERE device = ?1",
                    params![saved],
                )?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn mark_all_ports_closed(&self) -> anyhow::Result<()> {
        self.writer()
            .execute("UPDATE saved_port SET active = 0 WHERE active != 0", [])?;
        Ok(())
    }
}

const INSERT_LINE_SQL: &str = "INSERT INTO lines (
    session_id, dir, start_wall_ns, end_wall_ns, start_mono_ns, end_mono_ns,
    start_chunk_id, end_chunk_id, start_off, end_off, break_chunk_id, break_off,
    broken, text
 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)";

fn insert_line(
    tx: &Transaction<'_>,
    session_id: i64,
    line: &FinishedLine,
) -> anyhow::Result<LineRow> {
    let mut stmt = tx.prepare_cached(INSERT_LINE_SQL)?;
    insert_line_stmt(tx, &mut stmt, session_id, line)
}

fn insert_line_stmt(
    tx: &Transaction<'_>,
    stmt: &mut Statement<'_>,
    session_id: i64,
    line: &FinishedLine,
) -> anyhow::Result<LineRow> {
    stmt.execute(params![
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
    ])?;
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
