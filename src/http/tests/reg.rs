use super::*;
use crate::db::{
    REG_TOTAL_WORDS, REG_TRACE_FLAG_KEYFRAME, REG_TRACE_HDR_LEN, REG_TRACE_MAGIC,
    REG_TRACE_VERSION, REG_WORDS_PER_PAGE,
};

fn build_kf(seq: u32, ts_bb_us: u64, base_val: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(REG_TRACE_HDR_LEN + REG_TOTAL_WORDS * 4);
    out.extend_from_slice(&REG_TRACE_MAGIC.to_le_bytes());
    out.push(REG_TRACE_VERSION);
    out.push(REG_TRACE_FLAG_KEYFRAME);
    out.push(1);
    out.push(2);
    out.extend_from_slice(&ts_bb_us.to_le_bytes());
    out.extend_from_slice(&seq.to_le_bytes());
    out.extend_from_slice(&0xFFFFu16.to_le_bytes());
    out.extend_from_slice(&0xFFFFu16.to_le_bytes());
    out.extend_from_slice(&(REG_TOTAL_WORDS as u16).to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&((REG_TOTAL_WORDS * 4) as u32).to_le_bytes());
    for i in 0..REG_TOTAL_WORDS {
        out.extend_from_slice(&(base_val + i as u32).to_le_bytes());
    }
    out
}

fn build_delta(seq: u32, ts_bb_us: u64, changes: &[(u16, u32)]) -> Vec<u8> {
    let mut dirty = 0u16;
    for &(idx, _) in changes {
        dirty |= 1u16 << (idx as usize / REG_WORDS_PER_PAGE);
    }
    let plen = (changes.len() * 6) as u32;
    let mut out = Vec::with_capacity(REG_TRACE_HDR_LEN + plen as usize);
    out.extend_from_slice(&REG_TRACE_MAGIC.to_le_bytes());
    out.push(REG_TRACE_VERSION);
    out.push(0);
    out.push(3);
    out.push(1);
    out.extend_from_slice(&ts_bb_us.to_le_bytes());
    out.extend_from_slice(&seq.to_le_bytes());
    out.extend_from_slice(&0xFFFFu16.to_le_bytes());
    out.extend_from_slice(&dirty.to_le_bytes());
    out.extend_from_slice(&(changes.len() as u16).to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&plen.to_le_bytes());
    for &(idx, val) in changes {
        out.extend_from_slice(&idx.to_le_bytes());
        out.extend_from_slice(&val.to_le_bytes());
    }
    out
}

#[tokio::test]
async fn reg_http_session_ingest_snapshot_diff_history() {
    let tmp = temp_db();
    let app = App::new(Arc::clone(&tmp.db));

    // 1. 创建寄存器会话
    let (status, created) = llm_body(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/reg/sessions")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({
                    "device_mac": "66000000",
                    "device_path": "sdio:0",
                    "role": "ap",
                    "page_mask": 65535
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let sid = created["session"]["id"].as_i64().unwrap();

    // 2. 二进制批量入库 (1 Keyframe + 1 Delta)
    let mut raw = build_kf(0, 50_000, 0x2000_0000);
    // word 512 = 0x800, word 923 = 0xE6C
    raw.extend_from_slice(&build_delta(1, 51_500, &[(512, 0x1122_3344), (923, 0x5566_7788)]));
    let (status, ing) = llm_body(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!("/api/reg/sessions/{sid}/ingest"))
            .header("content-type", "application/octet-stream")
            .body(Body::from(raw))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{ing}");
    assert_eq!(ing["inserted"], 2);
    assert_eq!(ing["keyframes"], 1);
    let f2 = ing["last_frame_id"].as_i64().unwrap();
    let f1 = f2 - 1;

    // 3. 查询单页快照 (page 8, words 格式)
    let (status, snap) = llm_body(
        app.clone(),
        Request::builder()
            .uri(format!("/api/reg/snapshot?session_id={sid}&frame_id={f2}&page=8&format=words"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{snap}");
    assert_eq!(snap["pages"].as_array().unwrap().len(), 1);
    assert_eq!(snap["pages"][0]["regs"][0], 0x1122_3344u64);
    assert_eq!(snap["pages"][0]["regs"][1], 0x2000_0000u64 + 513);

    // 4. 对比两帧 diff
    let (status, diff) = llm_body(
        app.clone(),
        Request::builder()
            .uri(format!("/api/reg/diff?session_id={sid}&from_frame_id={f1}&to_frame_id={f2}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{diff}");
    assert_eq!(diff["diff_count"], 2);
    assert_eq!(diff["diffs"][0]["addr"], "0x0A110800");
    assert_eq!(diff["diffs"][0]["after"], "0x11223344");

    // 5. 追踪单寄存器历史 (0xE6C)
    let (status, hist) = llm_body(
        app.clone(),
        Request::builder()
            .uri(format!("/api/reg/history?session_id={sid}&addr=0xE6C"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{hist}");
    assert_eq!(hist["count"], 2);
    assert_eq!(hist["points"][1]["value"], "0x55667788");

    // 6. 结束会话
    let (status, ended) = llm_body(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!("/api/reg/sessions/{sid}/end"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{ended}");
    assert!(ended["session"]["ended_wall_ns"].is_i64());
}
