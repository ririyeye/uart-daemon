//! 基带寄存器 FSM 追踪的 HTTP 入库与查询接口 (`/api/reg/*`)。

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Value};

use super::error::{blocking, ApiError};
use crate::app::App;
use crate::db::{
    RegFrameFilter, RegFrameRow, RegSessionInput, RegSessionRow, RegSnapshotSelector, BB_REG_BASE,
    REG_PAGE_NUM, REG_TOTAL_WORDS, REG_WORDS_PER_PAGE,
};
use crate::timeutil::{format_local_ns, stamp, Stamp};

#[derive(Deserialize)]
pub(in crate::http) struct CreateRegSessionBody {
    pub device_mac: String,
    pub device_path: Option<String>,
    pub role: Option<String>,
    pub page_mask: Option<u16>,
}

#[derive(Deserialize)]
pub(in crate::http) struct ListRegSessionsQuery {
    pub device_mac: Option<String>,
    pub limit: Option<usize>,
}

#[derive(Deserialize)]
pub(in crate::http) struct IngestRegQuery {
    pub ts_wall_ns: Option<i64>,
    pub ts_mono_ns: Option<i64>,
}

#[derive(Deserialize)]
pub(in crate::http) struct RegFramesQuery {
    pub session_id: Option<i64>,
    pub after_id: Option<i64>,
    pub before_id: Option<i64>,
    pub from_wall_ns: Option<i64>,
    pub to_wall_ns: Option<i64>,
    pub from_bb_us: Option<i64>,
    pub to_bb_us: Option<i64>,
    pub fsm_user: Option<u8>,
    pub fsm_dir: Option<u8>,
    pub page: Option<u8>,
    pub keyframe_only: Option<bool>,
    pub limit: Option<usize>,
}

#[derive(Deserialize)]
pub(in crate::http) struct RegSnapshotQuery {
    pub session_id: Option<i64>,
    pub frame_id: Option<i64>,
    pub ts_wall_ns: Option<i64>,
    pub ts_bb_us: Option<i64>,
    pub page: Option<u8>,
    pub format: Option<String>,
}

#[derive(Deserialize)]
pub(in crate::http) struct RegDiffQuery {
    pub session_id: Option<i64>,
    pub from_frame_id: Option<i64>,
    pub from_wall_ns: Option<i64>,
    pub from_bb_us: Option<i64>,
    pub to_frame_id: Option<i64>,
    pub to_wall_ns: Option<i64>,
    pub to_bb_us: Option<i64>,
    pub page: Option<u8>,
}

#[derive(Deserialize)]
pub(in crate::http) struct RegHistoryQuery {
    pub session_id: Option<i64>,
    pub addr: Option<String>,
    pub page: Option<u8>,
    pub offset: Option<String>,
    pub from_wall_ns: Option<i64>,
    pub to_wall_ns: Option<i64>,
    pub limit: Option<usize>,
}

fn reg_session_json(row: &RegSessionRow) -> Value {
    json!({
        "id": row.id,
        "device_mac": row.device_mac,
        "device_path": row.device_path,
        "role": row.role,
        "page_mask": row.page_mask,
        "page_mask_hex": format!("0x{:04X}", row.page_mask),
        "started_wall_ns": row.started_wall_ns,
        "started_time": format_local_ns(row.started_wall_ns),
        "started_mono_ns": row.started_mono_ns,
        "ended_wall_ns": row.ended_wall_ns,
        "ended_time": row.ended_wall_ns.map(format_local_ns),
        "ended_mono_ns": row.ended_mono_ns,
        "frame_count": row.frame_count,
        "keyframe_count": row.keyframe_count,
        "drop_count": row.drop_count,
        "payload_bytes": row.payload_bytes,
    })
}

fn reg_frame_json(row: &RegFrameRow) -> Value {
    json!({
        "id": row.id,
        "session_id": row.session_id,
        "seq": row.seq,
        "ts_wall_ns": row.ts_wall_ns,
        "time": format_local_ns(row.ts_wall_ns),
        "ts_mono_ns": row.ts_mono_ns,
        "ts_bb_us": row.ts_bb_us,
        "fsm_user": row.fsm_user,
        "fsm_dir": row.fsm_dir,
        "flags": row.flags,
        "is_keyframe": row.is_keyframe,
        "keyframe_id": row.keyframe_id,
        "page_mask": row.page_mask,
        "dirty_page_mask": row.dirty_page_mask,
        "dirty_page_mask_hex": format!("0x{:04X}", row.dirty_page_mask),
        "changed_cnt": row.changed_cnt,
        "drop_cnt": row.drop_cnt,
        "payload_len": row.payload_len,
    })
}

fn resolve_session_id(app: &App, requested: Option<i64>) -> Result<i64, ApiError> {
    if let Some(id) = requested {
        return Ok(id);
    }
    app.db()
        .latest_reg_session_id()
        .map_err(|err| ApiError::internal(err.to_string()))?
        .ok_or_else(|| ApiError::bad("还没有任何寄存器追踪会话"))
}

fn parse_u32_smart(raw: &str) -> Result<u32, ApiError> {
    let s = raw.trim();
    if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        u32::from_str_radix(hex, 16).map_err(|_| ApiError::bad(format!("无效十六进制数: {raw}")))
    } else {
        s.parse::<u32>()
            .map_err(|_| ApiError::bad(format!("无效数值: {raw}")))
    }
}

fn resolve_word_idx(
    addr: Option<&str>,
    page: Option<u8>,
    offset: Option<&str>,
) -> Result<u16, ApiError> {
    if let Some(raw_addr) = addr {
        let v = parse_u32_smart(raw_addr)?;
        let rel = if v >= BB_REG_BASE {
            v - BB_REG_BASE
        } else {
            v
        };
        if rel as usize >= REG_TOTAL_WORDS * 4 {
            return Err(ApiError::bad(format!(
                "寄存器地址 0x{v:X} 超出 16 页范围 (0x000~0xFFF)"
            )));
        }
        return Ok((rel / 4) as u16);
    }
    if let (Some(p), Some(raw_off)) = (page, offset) {
        if (p as usize) >= REG_PAGE_NUM {
            return Err(ApiError::bad(format!("页号 {p} 超出 0..15")));
        }
        let off = parse_u32_smart(raw_off)?;
        if off >= 256 {
            return Err(ApiError::bad(format!("页内偏移 0x{off:X} 超出 0x00..0xFF")));
        }
        return Ok((p as u16) * (REG_WORDS_PER_PAGE as u16) + (off / 4) as u16);
    }
    Err(ApiError::bad(
        "请提供 addr（如 0x800 或 0x0A110800）或 page + offset",
    ))
}

fn build_selector(
    frame_id: Option<i64>,
    ts_wall_ns: Option<i64>,
    ts_bb_us: Option<i64>,
) -> RegSnapshotSelector {
    if let Some(id) = frame_id {
        RegSnapshotSelector::FrameId(id)
    } else if let Some(ts) = ts_wall_ns {
        RegSnapshotSelector::WallNs(ts)
    } else if let Some(ts) = ts_bb_us {
        RegSnapshotSelector::BbUs(ts)
    } else {
        RegSnapshotSelector::Latest
    }
}

pub(in crate::http) async fn create_reg_session(
    State(app): State<App>,
    Json(body): Json<CreateRegSessionBody>,
) -> Result<Json<Value>, ApiError> {
    let device_mac = body.device_mac.trim().to_string();
    if device_mac.is_empty() {
        return Err(ApiError::bad("device_mac 不能为空"));
    }
    let input = RegSessionInput {
        device_mac,
        device_path: body.device_path.unwrap_or_default(),
        role: body.role.unwrap_or_default(),
        page_mask: body.page_mask.unwrap_or(0xFFFF),
    };
    let ts = stamp();
    let app2 = app.clone();
    let row = blocking(move || {
        app2.db()
            .insert_reg_session(&input, ts)
            .map_err(|err| ApiError::internal(err.to_string()))
    })
    .await?;
    Ok(Json(json!({
        "ok": true,
        "session": reg_session_json(&row),
    })))
}

pub(in crate::http) async fn end_reg_session(
    State(app): State<App>,
    Path(id): Path<i64>,
) -> Result<Json<Value>, ApiError> {
    let ts = stamp();
    let app2 = app.clone();
    let row = blocking(move || {
        app2.db()
            .end_reg_session(id, ts)
            .map_err(|err| ApiError::internal(err.to_string()))?;
        app2.db()
            .get_reg_session(id)
            .map_err(|err| ApiError::internal(err.to_string()))?
            .ok_or_else(|| ApiError::bad(format!("寄存器会话 {id} 不存在")))
    })
    .await?;
    Ok(Json(json!({
        "ok": true,
        "session": reg_session_json(&row),
    })))
}

pub(in crate::http) async fn list_reg_sessions(
    State(app): State<App>,
    Query(query): Query<ListRegSessionsQuery>,
) -> Result<Json<Value>, ApiError> {
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let mac = query.device_mac;
    let app2 = app.clone();
    let rows = blocking(move || {
        app2.db()
            .list_reg_sessions(mac.as_deref(), limit)
            .map_err(|err| ApiError::internal(err.to_string()))
    })
    .await?;
    let sessions: Vec<Value> = rows.iter().map(reg_session_json).collect();
    Ok(Json(json!({
        "ok": true,
        "sessions": sessions,
    })))
}

pub(in crate::http) async fn ingest_reg_frames(
    State(app): State<App>,
    Path(session_id): Path<i64>,
    Query(query): Query<IngestRegQuery>,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    let now = stamp();
    let arrival = Stamp {
        wall_ns: query.ts_wall_ns.unwrap_or(now.wall_ns),
        mono_ns: query.ts_mono_ns.unwrap_or(now.mono_ns),
    };
    let app2 = app.clone();
    let res = blocking(move || {
        app2.db()
            .ingest_reg_batch(session_id, &body, arrival)
            .map_err(|err| {
                let msg = err.to_string();
                if msg.contains("不存在")
                    || msg.contains("截断")
                    || msg.contains("magic")
                    || msg.contains("版本")
                    || msg.contains("不匹配")
                    || msg.contains("越界")
                    || msg.contains("过大")
                {
                    ApiError::bad(msg)
                } else {
                    ApiError::internal(msg)
                }
            })
    })
    .await?;
    Ok(Json(json!({
        "ok": true,
        "inserted": res.inserted,
        "keyframes": res.keyframes,
        "drops": res.drops,
        "payload_bytes": res.payload_bytes,
        "last_frame_id": res.last_frame_id,
    })))
}

pub(in crate::http) async fn query_reg_frames(
    State(app): State<App>,
    Query(query): Query<RegFramesQuery>,
) -> Result<Json<Value>, ApiError> {
    if let Some(p) = query.page {
        if (p as usize) >= REG_PAGE_NUM {
            return Err(ApiError::bad(format!("页号 {p} 超出 0..15")));
        }
    }
    let app2 = app.clone();
    let (session_id, rows) = blocking(move || {
        let session_id = resolve_session_id(&app2, query.session_id)?;
        let filter = RegFrameFilter {
            session_id,
            after_id: query.after_id,
            before_id: query.before_id,
            from_wall_ns: query.from_wall_ns,
            to_wall_ns: query.to_wall_ns,
            from_bb_us: query.from_bb_us,
            to_bb_us: query.to_bb_us,
            fsm_user: query.fsm_user,
            fsm_dir: query.fsm_dir,
            page: query.page,
            keyframe_only: query.keyframe_only.unwrap_or(false),
            limit: query.limit.unwrap_or(200),
        };
        let rows = app2
            .db()
            .query_reg_frames(&filter)
            .map_err(|err| ApiError::internal(err.to_string()))?;
        Ok((session_id, rows))
    })
    .await?;
    let frames: Vec<Value> = rows.iter().map(reg_frame_json).collect();
    Ok(Json(json!({
        "ok": true,
        "session_id": session_id,
        "count": frames.len(),
        "frames": frames,
    })))
}

pub(in crate::http) async fn reg_snapshot(
    State(app): State<App>,
    Query(query): Query<RegSnapshotQuery>,
) -> Result<Json<Value>, ApiError> {
    if let Some(p) = query.page {
        if (p as usize) >= REG_PAGE_NUM {
            return Err(ApiError::bad(format!("页号 {p} 超出 0..15")));
        }
    }
    let as_words = query.format.as_deref() == Some("words");
    let selector = build_selector(query.frame_id, query.ts_wall_ns, query.ts_bb_us);
    let page_filter = query.page;
    let app2 = app.clone();
    let snap = blocking(move || {
        let session_id = resolve_session_id(&app2, query.session_id)?;
        app2.db()
            .reconstruct_reg_snapshot(session_id, selector)
            .map_err(|err| ApiError::internal(err.to_string()))?
            .ok_or_else(|| ApiError::bad("未找到匹配的寄存器快照帧"))
    })
    .await?;

    let (start_p, end_p) = match page_filter {
        Some(p) => (p as usize, p as usize + 1),
        None => (0, REG_PAGE_NUM),
    };

    let mut pages = Vec::with_capacity(end_p - start_p);
    for p in start_p..end_p {
        let base = p * REG_WORDS_PER_PAGE;
        let slice = &snap.words[base..base + REG_WORDS_PER_PAGE];
        let valid = (snap.valid_page_mask & (1u16 << p)) != 0;
        let regs = if as_words {
            json!(slice)
        } else {
            let hex: Vec<String> = slice.iter().map(|v| format!("0x{v:08X}")).collect();
            json!(hex)
        };
        pages.push(json!({
            "page": p,
            "base_addr": format!("0x{:08X}", BB_REG_BASE + (p as u32) * 256),
            "valid": valid,
            "regs": regs,
        }));
    }

    Ok(Json(json!({
        "ok": true,
        "frame": reg_frame_json(&snap.frame),
        "replayed_frames": snap.replayed_frames,
        "valid_page_mask": snap.valid_page_mask,
        "valid_page_mask_hex": format!("0x{:04X}", snap.valid_page_mask),
        "pages": pages,
    })))
}

pub(in crate::http) async fn reg_diff(
    State(app): State<App>,
    Query(query): Query<RegDiffQuery>,
) -> Result<Json<Value>, ApiError> {
    if let Some(p) = query.page {
        if (p as usize) >= REG_PAGE_NUM {
            return Err(ApiError::bad(format!("页号 {p} 超出 0..15")));
        }
    }
    if query.from_frame_id.is_none()
        && query.from_wall_ns.is_none()
        && query.from_bb_us.is_none()
    {
        return Err(ApiError::bad(
            "请指定起点: from_frame_id / from_wall_ns / from_bb_us",
        ));
    }
    let from_sel = build_selector(query.from_frame_id, query.from_wall_ns, query.from_bb_us);
    let to_sel = build_selector(query.to_frame_id, query.to_wall_ns, query.to_bb_us);
    let page_filter = query.page;
    let app2 = app.clone();
    let diff = blocking(move || {
        let session_id = resolve_session_id(&app2, query.session_id)?;
        app2.db()
            .diff_reg_snapshots(session_id, from_sel, to_sel, page_filter)
            .map_err(|err| ApiError::internal(err.to_string()))?
            .ok_or_else(|| ApiError::bad("未找到用于对比的寄存器帧"))
    })
    .await?;

    let entries: Vec<Value> = diff
        .entries
        .iter()
        .map(|e| {
            json!({
                "word_idx": e.word_idx,
                "page": e.page,
                "offset": format!("0x{:03X}", e.offset),
                "addr": format!("0x{:08X}", e.addr),
                "before": format!("0x{:08X}", e.before),
                "after": format!("0x{:08X}", e.after),
                "before_u32": e.before,
                "after_u32": e.after,
            })
        })
        .collect();

    Ok(Json(json!({
        "ok": true,
        "from": reg_frame_json(&diff.from),
        "to": reg_frame_json(&diff.to),
        "diff_count": entries.len(),
        "diffs": entries,
    })))
}

pub(in crate::http) async fn reg_history(
    State(app): State<App>,
    Query(query): Query<RegHistoryQuery>,
) -> Result<Json<Value>, ApiError> {
    let word_idx = resolve_word_idx(query.addr.as_deref(), query.page, query.offset.as_deref())?;
    let limit = query.limit.unwrap_or(500);
    let app2 = app.clone();
    let (session_id, points) = blocking(move || {
        let session_id = resolve_session_id(&app2, query.session_id)?;
        let points = app2
            .db()
            .query_reg_history(
                session_id,
                word_idx,
                query.from_wall_ns,
                query.to_wall_ns,
                limit,
            )
            .map_err(|err| ApiError::internal(err.to_string()))?;
        Ok((session_id, points))
    })
    .await?;

    let page = (word_idx as usize) / REG_WORDS_PER_PAGE;
    let offset = (word_idx as u32) * 4;
    let addr = BB_REG_BASE + offset;

    let items: Vec<Value> = points
        .iter()
        .map(|pt| {
            json!({
                "frame_id": pt.frame_id,
                "seq": pt.seq,
                "ts_wall_ns": pt.ts_wall_ns,
                "time": format_local_ns(pt.ts_wall_ns),
                "ts_mono_ns": pt.ts_mono_ns,
                "ts_bb_us": pt.ts_bb_us,
                "fsm_user": pt.fsm_user,
                "fsm_dir": pt.fsm_dir,
                "is_keyframe": pt.is_keyframe,
                "value": format!("0x{:08X}", pt.value),
                "value_u32": pt.value,
            })
        })
        .collect();

    Ok(Json(json!({
        "ok": true,
        "session_id": session_id,
        "word_idx": word_idx,
        "page": page,
        "offset": format!("0x{:03X}", offset),
        "addr": format!("0x{:08X}", addr),
        "count": items.len(),
        "points": items,
    })))
}
