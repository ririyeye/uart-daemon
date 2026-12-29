//! 基带寄存器 FSM 追踪独立表 (`reg_sessions` / `reg_frames`) 的解析、入库与还原查询。

use anyhow::{bail, Context};
use rusqlite::{params, OptionalExtension, Row};

use super::Db;
use crate::timeutil::Stamp;

pub const REG_TRACE_MAGIC: u32 = 0x3154_4752; // "RGT1" little-endian
pub const REG_TRACE_VERSION: u8 = 1;
pub const REG_TRACE_HDR_LEN: usize = 32;

pub const REG_TRACE_FLAG_KEYFRAME: u8 = 1 << 0;
#[allow(dead_code)]
pub const REG_TRACE_FLAG_TRSWT: u8 = 1 << 1;
#[allow(dead_code)]
pub const REG_TRACE_FLAG_OVERFLOW: u8 = 1 << 2;

pub const BB_REG_BASE: u32 = 0x0A11_0000;
pub const REG_PAGE_NUM: usize = 16;
pub const REG_WORDS_PER_PAGE: usize = 64;
pub const REG_TOTAL_WORDS: usize = REG_PAGE_NUM * REG_WORDS_PER_PAGE;
pub const REG_MAX_PAYLOAD: usize = REG_TOTAL_WORDS * 4;

const REG_SESSION_COLS: &str = "id, device_mac, device_path, role, page_mask, \
    started_wall_ns, started_mono_ns, ended_wall_ns, ended_mono_ns, \
    frame_count, keyframe_count, drop_count, payload_bytes";

const REG_FRAME_META_COLS: &str = "id, session_id, seq, ts_wall_ns, ts_mono_ns, ts_bb_us, \
    fsm_user, fsm_dir, flags, is_keyframe, keyframe_id, page_mask, dirty_page_mask, \
    changed_cnt, drop_cnt, LENGTH(payload)";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegSessionInput {
    pub device_mac: String,
    pub device_path: String,
    pub role: String,
    pub page_mask: u16,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegSessionRow {
    pub id: i64,
    pub device_mac: String,
    pub device_path: String,
    pub role: String,
    pub page_mask: u16,
    pub started_wall_ns: i64,
    pub started_mono_ns: i64,
    pub ended_wall_ns: Option<i64>,
    pub ended_mono_ns: Option<i64>,
    pub frame_count: i64,
    pub keyframe_count: i64,
    pub drop_count: i64,
    pub payload_bytes: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegFrameRow {
    pub id: i64,
    pub session_id: i64,
    pub seq: u32,
    pub ts_wall_ns: i64,
    pub ts_mono_ns: i64,
    pub ts_bb_us: i64,
    pub fsm_user: u8,
    pub fsm_dir: u8,
    pub flags: u8,
    pub is_keyframe: bool,
    pub keyframe_id: i64,
    pub page_mask: u16,
    pub dirty_page_mask: u16,
    pub changed_cnt: u16,
    pub drop_cnt: u16,
    pub payload_len: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegIngestResult {
    pub inserted: usize,
    pub keyframes: usize,
    pub drops: u64,
    pub payload_bytes: u64,
    pub last_frame_id: Option<i64>,
}

#[derive(Clone, Debug, Default)]
pub struct RegFrameFilter {
    pub session_id: i64,
    pub after_id: Option<i64>,
    pub before_id: Option<i64>,
    pub from_wall_ns: Option<i64>,
    pub to_wall_ns: Option<i64>,
    pub from_bb_us: Option<i64>,
    pub to_bb_us: Option<i64>,
    pub fsm_user: Option<u8>,
    pub fsm_dir: Option<u8>,
    pub page: Option<u8>,
    pub keyframe_only: bool,
    pub limit: usize,
}

#[derive(Clone, Copy, Debug)]
pub enum RegSnapshotSelector {
    Latest,
    FrameId(i64),
    WallNs(i64),
    BbUs(i64),
}

#[derive(Clone, Debug)]
pub struct RegSnapshot {
    pub frame: RegFrameRow,
    pub replayed_frames: usize,
    pub valid_page_mask: u16,
    pub words: [u32; REG_TOTAL_WORDS],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegDiffEntry {
    pub word_idx: u16,
    pub page: u8,
    pub offset: u16,
    pub addr: u32,
    pub before: u32,
    pub after: u32,
}

#[derive(Clone, Debug)]
pub struct RegDiffResult {
    pub from: RegFrameRow,
    pub to: RegFrameRow,
    pub entries: Vec<RegDiffEntry>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegHistoryPoint {
    pub frame_id: i64,
    pub seq: u32,
    pub ts_wall_ns: i64,
    pub ts_mono_ns: i64,
    pub ts_bb_us: i64,
    pub fsm_user: u8,
    pub fsm_dir: u8,
    pub is_keyframe: bool,
    pub value: u32,
}

#[derive(Clone, Copy, Debug)]
pub struct ParsedRegFrame<'a> {
    pub flags: u8,
    pub fsm_user: u8,
    pub fsm_dir: u8,
    pub ts_bb_us: u64,
    pub seq: u32,
    pub page_mask: u16,
    pub dirty_page_mask: u16,
    pub changed_cnt: u16,
    pub drop_cnt: u16,
    pub payload: &'a [u8],
}

impl ParsedRegFrame<'_> {
    pub fn is_keyframe(&self) -> bool {
        (self.flags & REG_TRACE_FLAG_KEYFRAME) != 0
    }
}

/// 解析连续拼接的 `RGT1` 帧批次（与 `bb_reg_trace_hdr_t` 严格对齐）。
pub fn parse_reg_batch(raw: &[u8]) -> anyhow::Result<Vec<ParsedRegFrame<'_>>> {
    let mut frames = Vec::new();
    let mut pos = 0usize;

    while pos < raw.len() {
        if raw.len() - pos < REG_TRACE_HDR_LEN {
            bail!(
                "寄存器帧头截断: offset={pos}, remain={}",
                raw.len() - pos
            );
        }
        let h = &raw[pos..pos + REG_TRACE_HDR_LEN];
        let magic = u32::from_le_bytes([h[0], h[1], h[2], h[3]]);
        if magic != REG_TRACE_MAGIC {
            bail!("寄存器帧 magic 非法: 0x{magic:08x} (offset={pos})");
        }
        let version = h[4];
        if version != REG_TRACE_VERSION {
            bail!("不支持的寄存器帧版本: {version} (offset={pos})");
        }
        let flags = h[5];
        let fsm_user = h[6];
        let fsm_dir = h[7];
        let ts_bb_us = u64::from_le_bytes([
            h[8], h[9], h[10], h[11], h[12], h[13], h[14], h[15],
        ]);
        let seq = u32::from_le_bytes([h[16], h[17], h[18], h[19]]);
        let page_mask = u16::from_le_bytes([h[20], h[21]]);
        let dirty_page_mask = u16::from_le_bytes([h[22], h[23]]);
        let changed_cnt = u16::from_le_bytes([h[24], h[25]]);
        let drop_cnt = u16::from_le_bytes([h[26], h[27]]);
        let payload_len = u32::from_le_bytes([h[28], h[29], h[30], h[31]]) as usize;

        if payload_len > REG_MAX_PAYLOAD {
            bail!("寄存器帧 payload 过大: {payload_len} > {REG_MAX_PAYLOAD} (seq={seq})");
        }
        let body_start = pos + REG_TRACE_HDR_LEN;
        let body_end = body_start
            .checked_add(payload_len)
            .context("寄存器帧长度溢出")?;
        if body_end > raw.len() {
            bail!(
                "寄存器帧 payload 截断: need={payload_len}, remain={} (seq={seq})",
                raw.len() - body_start
            );
        }
        let payload = &raw[body_start..body_end];
        let is_kf = (flags & REG_TRACE_FLAG_KEYFRAME) != 0;

        if is_kf {
            let expected_words = (page_mask.count_ones() as usize) * REG_WORDS_PER_PAGE;
            if changed_cnt as usize != expected_words || payload_len != expected_words * 4 {
                bail!(
                    "关键帧长度不匹配: page_mask=0x{page_mask:04x}, changed_cnt={changed_cnt}, payload_len={payload_len}"
                );
            }
        } else {
            if payload_len != (changed_cnt as usize) * 6 {
                bail!(
                    "Delta 帧长度不匹配: changed_cnt={changed_cnt}, payload_len={payload_len}"
                );
            }
            for chunk in payload.chunks_exact(6) {
                let word_idx = u16::from_le_bytes([chunk[0], chunk[1]]) as usize;
                if word_idx >= REG_TOTAL_WORDS {
                    bail!("Delta word_idx 越界: {word_idx} (seq={seq})");
                }
            }
        }

        frames.push(ParsedRegFrame {
            flags,
            fsm_user,
            fsm_dir,
            ts_bb_us,
            seq,
            page_mask,
            dirty_page_mask,
            changed_cnt,
            drop_cnt,
            payload,
        });
        pos = body_end;
    }

    Ok(frames)
}

fn apply_frame_payload(
    words: &mut [u32; REG_TOTAL_WORDS],
    valid_page_mask: &mut u16,
    is_keyframe: bool,
    page_mask: u16,
    payload: &[u8],
) -> anyhow::Result<()> {
    if is_keyframe {
        let mut cursor = 0usize;
        for page in 0..REG_PAGE_NUM {
            if (page_mask & (1u16 << page)) == 0 {
                continue;
            }
            let base = page * REG_WORDS_PER_PAGE;
            for w in 0..REG_WORDS_PER_PAGE {
                let off = cursor * 4;
                if off + 4 > payload.len() {
                    bail!("关键帧 payload 长度不足");
                }
                words[base + w] = u32::from_le_bytes([
                    payload[off],
                    payload[off + 1],
                    payload[off + 2],
                    payload[off + 3],
                ]);
                cursor += 1;
            }
        }
        *valid_page_mask |= page_mask;
    } else {
        for chunk in payload.chunks_exact(6) {
            let word_idx = u16::from_le_bytes([chunk[0], chunk[1]]) as usize;
            if word_idx < REG_TOTAL_WORDS {
                words[word_idx] = u32::from_le_bytes([chunk[2], chunk[3], chunk[4], chunk[5]]);
                let page = word_idx / REG_WORDS_PER_PAGE;
                *valid_page_mask |= 1u16 << page;
            }
        }
    }
    Ok(())
}

fn extract_word_from_payload(
    is_keyframe: bool,
    page_mask: u16,
    payload: &[u8],
    target_word_idx: u16,
) -> Option<u32> {
    let target = target_word_idx as usize;
    let target_page = target / REG_WORDS_PER_PAGE;
    let target_in_page = target % REG_WORDS_PER_PAGE;

    if is_keyframe {
        if (page_mask & (1u16 << target_page)) == 0 {
            return None;
        }
        let preceding_pages = (page_mask & ((1u16 << target_page) - 1)).count_ones() as usize;
        let word_pos = preceding_pages * REG_WORDS_PER_PAGE + target_in_page;
        let off = word_pos * 4;
        if off + 4 <= payload.len() {
            return Some(u32::from_le_bytes([
                payload[off],
                payload[off + 1],
                payload[off + 2],
                payload[off + 3],
            ]));
        }
        None
    } else {
        for chunk in payload.chunks_exact(6) {
            let word_idx = u16::from_le_bytes([chunk[0], chunk[1]]);
            if word_idx == target_word_idx {
                return Some(u32::from_le_bytes([chunk[2], chunk[3], chunk[4], chunk[5]]));
            }
        }
        None
    }
}

fn map_reg_session(row: &Row<'_>) -> rusqlite::Result<RegSessionRow> {
    Ok(RegSessionRow {
        id: row.get(0)?,
        device_mac: row.get(1)?,
        device_path: row.get(2)?,
        role: row.get(3)?,
        page_mask: row.get::<_, i64>(4)? as u16,
        started_wall_ns: row.get(5)?,
        started_mono_ns: row.get(6)?,
        ended_wall_ns: row.get(7)?,
        ended_mono_ns: row.get(8)?,
        frame_count: row.get(9)?,
        keyframe_count: row.get(10)?,
        drop_count: row.get(11)?,
        payload_bytes: row.get(12)?,
    })
}

fn map_reg_frame_meta(row: &Row<'_>) -> rusqlite::Result<RegFrameRow> {
    Ok(RegFrameRow {
        id: row.get(0)?,
        session_id: row.get(1)?,
        seq: row.get::<_, i64>(2)? as u32,
        ts_wall_ns: row.get(3)?,
        ts_mono_ns: row.get(4)?,
        ts_bb_us: row.get(5)?,
        fsm_user: row.get::<_, i64>(6)? as u8,
        fsm_dir: row.get::<_, i64>(7)? as u8,
        flags: row.get::<_, i64>(8)? as u8,
        is_keyframe: row.get::<_, i64>(9)? != 0,
        keyframe_id: row.get(10)?,
        page_mask: row.get::<_, i64>(11)? as u16,
        dirty_page_mask: row.get::<_, i64>(12)? as u16,
        changed_cnt: row.get::<_, i64>(13)? as u16,
        drop_cnt: row.get::<_, i64>(14)? as u16,
        payload_len: row.get::<_, i64>(15)?.max(0) as usize,
    })
}

impl Db {
    pub fn insert_reg_session(
        &self,
        input: &RegSessionInput,
        ts: Stamp,
    ) -> anyhow::Result<RegSessionRow> {
        let mut conn = self.writer();
        self.ensure_capacity(&mut conn, 4096)?;
        conn.execute(
            "INSERT INTO reg_sessions (
                device_mac, device_path, role, page_mask,
                started_wall_ns, started_mono_ns
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                input.device_mac,
                input.device_path,
                input.role,
                input.page_mask as i64,
                ts.wall_ns,
                ts.mono_ns,
            ],
        )?;
        let id = conn.last_insert_rowid();
        Ok(RegSessionRow {
            id,
            device_mac: input.device_mac.clone(),
            device_path: input.device_path.clone(),
            role: input.role.clone(),
            page_mask: input.page_mask,
            started_wall_ns: ts.wall_ns,
            started_mono_ns: ts.mono_ns,
            ended_wall_ns: None,
            ended_mono_ns: None,
            frame_count: 0,
            keyframe_count: 0,
            drop_count: 0,
            payload_bytes: 0,
        })
    }

    pub fn end_reg_session(&self, id: i64, ts: Stamp) -> anyhow::Result<bool> {
        let changed = self.writer().execute(
            "UPDATE reg_sessions
             SET ended_wall_ns = ?1, ended_mono_ns = ?2
             WHERE id = ?3 AND ended_wall_ns IS NULL",
            params![ts.wall_ns, ts.mono_ns, id],
        )?;
        Ok(changed > 0)
    }

    pub fn get_reg_session(&self, id: i64) -> anyhow::Result<Option<RegSessionRow>> {
        let conn = self.reader();
        let sql = format!("SELECT {REG_SESSION_COLS} FROM reg_sessions WHERE id = ?1");
        Ok(conn
            .query_row(&sql, params![id], map_reg_session)
            .optional()?)
    }

    pub fn latest_reg_session_id(&self) -> anyhow::Result<Option<i64>> {
        let conn = self.reader();
        Ok(conn
            .query_row("SELECT MAX(id) FROM reg_sessions", [], |row| row.get(0))
            .optional()?
            .flatten())
    }

    pub fn list_reg_sessions(
        &self,
        device_mac: Option<&str>,
        limit: usize,
    ) -> anyhow::Result<Vec<RegSessionRow>> {
        let conn = self.reader();
        let limit = limit.clamp(1, 200) as i64;
        if let Some(mac) = device_mac.filter(|s| !s.trim().is_empty()) {
            let sql = format!(
                "SELECT {REG_SESSION_COLS} FROM reg_sessions
                 WHERE device_mac = ?1
                 ORDER BY id DESC LIMIT ?2"
            );
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt
                .query_map(params![mac, limit], map_reg_session)?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        } else {
            let sql = format!(
                "SELECT {REG_SESSION_COLS} FROM reg_sessions
                 ORDER BY id DESC LIMIT ?1"
            );
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt
                .query_map(params![limit], map_reg_session)?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        }
    }

    /// 批量解析并写入一组二进制 `RGT1` 帧，按批内 `ts_bb_us` 相对差值精确对齐墙上时钟。
    pub fn ingest_reg_batch(
        &self,
        session_id: i64,
        raw: &[u8],
        arrival_ts: Stamp,
    ) -> anyhow::Result<RegIngestResult> {
        let frames = parse_reg_batch(raw)?;
        if frames.is_empty() {
            return Ok(RegIngestResult {
                inserted: 0,
                keyframes: 0,
                drops: 0,
                payload_bytes: 0,
                last_frame_id: None,
            });
        }

        let payload_sum: u64 = frames.iter().map(|f| f.payload.len() as u64).sum();
        let incoming = payload_sum
            .saturating_add((frames.len() as u64).saturating_mul(256))
            .saturating_add(8192);

        let mut conn = self.writer();
        self.ensure_capacity(&mut conn, incoming)?;

        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM reg_sessions WHERE id = ?1",
                params![session_id],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
        if !exists {
            bail!("寄存器会话 {session_id} 不存在");
        }

        let mut current_kf_id: i64 = conn
            .query_row(
                "SELECT id FROM reg_frames
                 WHERE session_id = ?1 AND is_keyframe = 1
                 ORDER BY id DESC LIMIT 1",
                params![session_id],
                |row| row.get(0),
            )
            .optional()?
            .unwrap_or(0);

        let last_bb_us = frames.last().map(|f| f.ts_bb_us).unwrap_or(0);
        let tx = conn.transaction()?;

        let mut keyframes = 0usize;
        let mut drops = 0u64;
        let mut last_frame_id = None;

        {
            let mut insert_stmt = tx.prepare_cached(
                "INSERT INTO reg_frames (
                    session_id, seq, ts_wall_ns, ts_mono_ns, ts_bb_us,
                    fsm_user, fsm_dir, flags, is_keyframe, keyframe_id,
                    page_mask, dirty_page_mask, changed_cnt, drop_cnt, payload
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
            )?;
            let mut fix_kf_stmt = tx.prepare_cached(
                "UPDATE reg_frames SET keyframe_id = ?1 WHERE id = ?1",
            )?;

            for f in &frames {
                // 批内按 ts_bb_us 差值反推各帧精确墙上/单调时间（限制 60s 内防时钟跳变异常）
                let delta_ns: i64 = if last_bb_us >= f.ts_bb_us {
                    let diff_us = last_bb_us - f.ts_bb_us;
                    if diff_us <= 60_000_000 {
                        (diff_us as i64).saturating_mul(1000)
                    } else {
                        0
                    }
                } else {
                    0
                };
                let wall_ns = arrival_ts.wall_ns.saturating_sub(delta_ns);
                let mono_ns = arrival_ts.mono_ns.saturating_sub(delta_ns);
                let is_kf = f.is_keyframe();

                insert_stmt.execute(params![
                    session_id,
                    f.seq as i64,
                    wall_ns,
                    mono_ns,
                    f.ts_bb_us as i64,
                    f.fsm_user as i64,
                    f.fsm_dir as i64,
                    f.flags as i64,
                    is_kf as i64,
                    current_kf_id,
                    f.page_mask as i64,
                    f.dirty_page_mask as i64,
                    f.changed_cnt as i64,
                    f.drop_cnt as i64,
                    f.payload,
                ])?;
                let id = tx.last_insert_rowid();
                if is_kf {
                    fix_kf_stmt.execute(params![id])?;
                    current_kf_id = id;
                    keyframes += 1;
                }
                drops = drops.saturating_add(f.drop_cnt as u64);
                last_frame_id = Some(id);
            }
        }

        tx.execute(
            "UPDATE reg_sessions
             SET frame_count    = frame_count + ?1,
                 keyframe_count = keyframe_count + ?2,
                 drop_count     = drop_count + ?3,
                 payload_bytes  = payload_bytes + ?4
             WHERE id = ?5",
            params![
                frames.len() as i64,
                keyframes as i64,
                drops as i64,
                payload_sum as i64,
                session_id,
            ],
        )?;
        tx.commit()?;

        Ok(RegIngestResult {
            inserted: frames.len(),
            keyframes,
            drops,
            payload_bytes: payload_sum,
            last_frame_id,
        })
    }

    pub fn query_reg_frames(&self, filter: &RegFrameFilter) -> anyhow::Result<Vec<RegFrameRow>> {
        use rusqlite::types::Value as SqlVal;

        let conn = self.reader();
        let limit = filter.limit.clamp(1, 2000) as i64;
        let page_bit = filter.page.map(|p| 1i64 << (p.min(15)));

        let mut sql = format!(
            "SELECT {REG_FRAME_META_COLS} FROM reg_frames WHERE session_id = ?1"
        );
        let mut args: Vec<SqlVal> = vec![SqlVal::Integer(filter.session_id)];
        let mut push_cond = |clause: &str, val: i64| {
            args.push(SqlVal::Integer(val));
            let idx = args.len();
            sql.push_str(&format!(" AND {clause} ?{idx}"));
        };

        if let Some(v) = filter.after_id {
            push_cond("id >", v);
        }
        if let Some(v) = filter.before_id {
            push_cond("id <", v);
        }
        if let Some(v) = filter.from_wall_ns {
            push_cond("ts_wall_ns >=", v);
        }
        if let Some(v) = filter.to_wall_ns {
            push_cond("ts_wall_ns <=", v);
        }
        if let Some(v) = filter.from_bb_us {
            push_cond("ts_bb_us >=", v);
        }
        if let Some(v) = filter.to_bb_us {
            push_cond("ts_bb_us <=", v);
        }
        if let Some(v) = filter.fsm_user {
            push_cond("fsm_user =", v as i64);
        }
        if let Some(v) = filter.fsm_dir {
            push_cond("fsm_dir =", v as i64);
        }
        if let Some(bit) = page_bit {
            args.push(SqlVal::Integer(bit));
            let idx = args.len();
            sql.push_str(&format!(" AND (dirty_page_mask & ?{idx}) != 0"));
        }
        if filter.keyframe_only {
            sql.push_str(" AND is_keyframe = 1");
        }

        // before_id 未给且 after_id 未给时默认取最新一段再按升序返回
        let reverse = filter.after_id.is_none()
            && filter.from_wall_ns.is_none()
            && filter.from_bb_us.is_none();
        args.push(SqlVal::Integer(limit));
        let limit_idx = args.len();
        if reverse {
            sql.push_str(&format!(" ORDER BY id DESC LIMIT ?{limit_idx}"));
        } else {
            sql.push_str(&format!(" ORDER BY id ASC LIMIT ?{limit_idx}"));
        }

        let mut stmt = conn.prepare(&sql)?;
        let mut rows = stmt
            .query_map(rusqlite::params_from_iter(args.iter()), map_reg_frame_meta)?
            .collect::<Result<Vec<_>, _>>()?;

        if reverse {
            rows.reverse();
        }
        Ok(rows)
    }

    fn resolve_reg_frame(
        &self,
        conn: &rusqlite::Connection,
        session_id: i64,
        selector: RegSnapshotSelector,
    ) -> anyhow::Result<Option<RegFrameRow>> {
        let row = match selector {
            RegSnapshotSelector::Latest => {
                let sql = format!(
                    "SELECT {REG_FRAME_META_COLS} FROM reg_frames
                     WHERE session_id = ?1
                     ORDER BY id DESC LIMIT 1"
                );
                conn.query_row(&sql, params![session_id], map_reg_frame_meta)
                    .optional()?
            }
            RegSnapshotSelector::FrameId(id) => {
                let sql = format!(
                    "SELECT {REG_FRAME_META_COLS} FROM reg_frames
                     WHERE session_id = ?1 AND id = ?2"
                );
                conn.query_row(&sql, params![session_id, id], map_reg_frame_meta)
                    .optional()?
            }
            RegSnapshotSelector::WallNs(ts) => {
                let sql = format!(
                    "SELECT {REG_FRAME_META_COLS} FROM reg_frames
                     WHERE session_id = ?1 AND ts_wall_ns <= ?2
                     ORDER BY ts_wall_ns DESC, id DESC LIMIT 1"
                );
                conn.query_row(&sql, params![session_id, ts], map_reg_frame_meta)
                    .optional()?
            }
            RegSnapshotSelector::BbUs(ts) => {
                let sql = format!(
                    "SELECT {REG_FRAME_META_COLS} FROM reg_frames
                     WHERE session_id = ?1 AND ts_bb_us <= ?2
                     ORDER BY ts_bb_us DESC, id DESC LIMIT 1"
                );
                conn.query_row(&sql, params![session_id, ts], map_reg_frame_meta)
                    .optional()?
            }
        };
        Ok(row)
    }

    /// 还原指定帧/时刻的完整 16 页寄存器快照（从最近关键帧重放到目标帧）。
    pub fn reconstruct_reg_snapshot(
        &self,
        session_id: i64,
        selector: RegSnapshotSelector,
    ) -> anyhow::Result<Option<RegSnapshot>> {
        let conn = self.reader();
        let Some(target) = self.resolve_reg_frame(&conn, session_id, selector)? else {
            return Ok(None);
        };
        let start_id = if target.keyframe_id > 0 {
            target.keyframe_id
        } else {
            0
        };

        let mut stmt = conn.prepare(
            "SELECT is_keyframe, page_mask, payload
             FROM reg_frames
             WHERE session_id = ?1 AND id >= ?2 AND id <= ?3
             ORDER BY id ASC",
        )?;

        let mut words = [0u32; REG_TOTAL_WORDS];
        let mut valid_page_mask = 0u16;
        let mut replayed = 0usize;

        let mut rows = stmt.query(params![session_id, start_id, target.id])?;
        while let Some(row) = rows.next()? {
            let is_kf = row.get::<_, i64>(0)? != 0;
            let page_mask = row.get::<_, i64>(1)? as u16;
            let payload: Vec<u8> = row.get(2)?;
            apply_frame_payload(&mut words, &mut valid_page_mask, is_kf, page_mask, &payload)?;
            replayed += 1;
        }

        Ok(Some(RegSnapshot {
            frame: target,
            replayed_frames: replayed,
            valid_page_mask,
            words,
        }))
    }

    /// 对比两个帧/时刻还原后的全量寄存器差异。
    pub fn diff_reg_snapshots(
        &self,
        session_id: i64,
        from: RegSnapshotSelector,
        to: RegSnapshotSelector,
        page_filter: Option<u8>,
    ) -> anyhow::Result<Option<RegDiffResult>> {
        let Some(snap_a) = self.reconstruct_reg_snapshot(session_id, from)? else {
            return Ok(None);
        };
        let Some(snap_b) = self.reconstruct_reg_snapshot(session_id, to)? else {
            return Ok(None);
        };

        let mut entries = Vec::new();
        let (start_p, end_p) = match page_filter {
            Some(p) if (p as usize) < REG_PAGE_NUM => (p as usize, p as usize + 1),
            _ => (0, REG_PAGE_NUM),
        };

        for p in start_p..end_p {
            let base = p * REG_WORDS_PER_PAGE;
            for w in 0..REG_WORDS_PER_PAGE {
                let idx = base + w;
                let before = snap_a.words[idx];
                let after = snap_b.words[idx];
                if before != after {
                    let offset = (idx * 4) as u16;
                    entries.push(RegDiffEntry {
                        word_idx: idx as u16,
                        page: p as u8,
                        offset,
                        addr: BB_REG_BASE + offset as u32,
                        before,
                        after,
                    });
                }
            }
        }

        Ok(Some(RegDiffResult {
            from: snap_a.frame,
            to: snap_b.frame,
            entries,
        }))
    }

    /// 追踪单个 32 位寄存器在时间窗口内的变化曲线（利用 `dirty_page_mask` 跳过无关帧）。
    pub fn query_reg_history(
        &self,
        session_id: i64,
        word_idx: u16,
        from_wall_ns: Option<i64>,
        to_wall_ns: Option<i64>,
        limit: usize,
    ) -> anyhow::Result<Vec<RegHistoryPoint>> {
        if word_idx as usize >= REG_TOTAL_WORDS {
            bail!("寄存器 word_idx 越界: {word_idx}");
        }
        let page = (word_idx as usize) / REG_WORDS_PER_PAGE;
        let page_bit = 1i64 << page;
        let limit = limit.clamp(1, 5000);

        use rusqlite::types::Value as SqlVal;

        let conn = self.reader();
        let mut sql = String::from(
            "SELECT id, seq, ts_wall_ns, ts_mono_ns, ts_bb_us,
                    fsm_user, fsm_dir, is_keyframe, page_mask, payload
             FROM reg_frames
             WHERE session_id = ?1
               AND (is_keyframe = 1 OR (dirty_page_mask & ?2) != 0)",
        );
        let mut args: Vec<SqlVal> = vec![SqlVal::Integer(session_id), SqlVal::Integer(page_bit)];
        if let Some(v) = from_wall_ns {
            args.push(SqlVal::Integer(v));
            let idx = args.len();
            sql.push_str(&format!(" AND ts_wall_ns >= ?{idx}"));
        }
        if let Some(v) = to_wall_ns {
            args.push(SqlVal::Integer(v));
            let idx = args.len();
            sql.push_str(&format!(" AND ts_wall_ns <= ?{idx}"));
        }
        sql.push_str(" ORDER BY id ASC");

        let mut stmt = conn.prepare(&sql)?;
        let mut rows = stmt.query(rusqlite::params_from_iter(args.iter()))?;

        let mut out = Vec::new();
        let mut last_val: Option<u32> = None;

        while let Some(row) = rows.next()? {
            let is_kf = row.get::<_, i64>(7)? != 0;
            let page_mask = row.get::<_, i64>(8)? as u16;
            let payload: Vec<u8> = row.get(9)?;
            let Some(val) = extract_word_from_payload(is_kf, page_mask, &payload, word_idx) else {
                continue;
            };
            if last_val == Some(val) {
                continue;
            }
            last_val = Some(val);
            out.push(RegHistoryPoint {
                frame_id: row.get(0)?,
                seq: row.get::<_, i64>(1)? as u32,
                ts_wall_ns: row.get(2)?,
                ts_mono_ns: row.get(3)?,
                ts_bb_us: row.get(4)?,
                fsm_user: row.get::<_, i64>(5)? as u8,
                fsm_dir: row.get::<_, i64>(6)? as u8,
                is_keyframe: is_kf,
                value: val,
            });
            if out.len() >= limit {
                break;
            }
        }

        Ok(out)
    }
}
