//! 建表、升级和 SQLite 连接参数。

use std::path::Path;

use anyhow::Context;
use rusqlite::Connection;
use tracing::{info, warn};

use super::prune::stored_bytes;

/// 检查点之后 WAL 文件最多留这么大。
pub(in crate::db) const WAL_LIMIT_BYTES: u64 = 32 * 1024 * 1024;
/// 已经很大的旧库不做整库 VACUUM，避免启动时再占一倍磁盘。
const RECLAIM_REWRITE_LIMIT: u64 = 512 * 1024 * 1024;

pub(in crate::db) const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS sessions (
    id              INTEGER PRIMARY KEY,
    device          TEXT    NOT NULL,
    baud            INTEGER NOT NULL,
    data_bits       INTEGER NOT NULL,
    parity          TEXT    NOT NULL,
    stop_bits       TEXT    NOT NULL,
    flow            TEXT    NOT NULL,
    dtr             INTEGER NOT NULL,
    rts             INTEGER NOT NULL,
    started_wall_ns INTEGER NOT NULL,
    started_mono_ns INTEGER NOT NULL,
    ended_wall_ns   INTEGER,
    ended_mono_ns   INTEGER,
    rx_bytes        INTEGER NOT NULL DEFAULT 0,
    tx_bytes        INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS chunks (
    id           INTEGER PRIMARY KEY,
    session_id   INTEGER NOT NULL REFERENCES sessions(id),
    dir          INTEGER NOT NULL CHECK (dir IN (0, 1)),
    ts_wall_ns   INTEGER NOT NULL,
    ts_mono_ns   INTEGER NOT NULL,
    data         BLOB    NOT NULL,
    source       TEXT
);
CREATE INDEX IF NOT EXISTS idx_chunks_session ON chunks(session_id, id);
CREATE INDEX IF NOT EXISTS idx_chunks_time ON chunks(session_id, ts_wall_ns);

CREATE TABLE IF NOT EXISTS lines (
    id              INTEGER PRIMARY KEY,
    session_id      INTEGER NOT NULL REFERENCES sessions(id),
    dir             INTEGER NOT NULL CHECK (dir IN (0, 1)),
    start_wall_ns   INTEGER NOT NULL,
    end_wall_ns     INTEGER NOT NULL,
    start_mono_ns   INTEGER NOT NULL,
    end_mono_ns     INTEGER NOT NULL,
    start_chunk_id  INTEGER NOT NULL REFERENCES chunks(id),
    end_chunk_id    INTEGER NOT NULL REFERENCES chunks(id),
    start_off       INTEGER NOT NULL,
    end_off         INTEGER NOT NULL,
    break_chunk_id  INTEGER REFERENCES chunks(id),
    break_off       INTEGER,
    broken          INTEGER NOT NULL,
    text            TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_lines_session ON lines(session_id, id);
CREATE INDEX IF NOT EXISTS idx_lines_time ON lines(session_id, start_wall_ns, end_wall_ns);
CREATE INDEX IF NOT EXISTS idx_lines_start_chunk ON lines(start_chunk_id);
CREATE INDEX IF NOT EXISTS idx_sessions_device ON sessions(device);

CREATE TABLE IF NOT EXISTS saved_port (
    device          TEXT PRIMARY KEY,
    baud            INTEGER NOT NULL,
    data_bits       INTEGER NOT NULL,
    parity          TEXT    NOT NULL,
    stop_bits       TEXT    NOT NULL,
    flow            TEXT    NOT NULL,
    dtr             INTEGER NOT NULL,
    rts             INTEGER NOT NULL,
    is_last         INTEGER NOT NULL DEFAULT 0,
    updated_wall_ns INTEGER NOT NULL
);
"#;

const MIGRATE_V1_TO_V2: &str = "
CREATE INDEX IF NOT EXISTS idx_sessions_device ON sessions(device);
CREATE TABLE IF NOT EXISTS saved_port (
    device          TEXT PRIMARY KEY,
    baud            INTEGER NOT NULL,
    data_bits       INTEGER NOT NULL,
    parity          TEXT    NOT NULL,
    stop_bits       TEXT    NOT NULL,
    flow            TEXT    NOT NULL,
    dtr             INTEGER NOT NULL,
    rts             INTEGER NOT NULL,
    is_last         INTEGER NOT NULL DEFAULT 0,
    updated_wall_ns INTEGER NOT NULL
);
";

const MIGRATE_V2_TO_V3: &str = "
CREATE INDEX IF NOT EXISTS idx_lines_start_chunk ON lines(start_chunk_id);
";

pub(in crate::db) fn migrate(conn: &Connection, version: i64) -> anyhow::Result<()> {
    match version {
        0 => {
            conn.execute_batch(SCHEMA).context("创建数据库表失败")?;
            conn.execute_batch("PRAGMA user_version = 3")
                .context("写入数据库版本失败")?;
        }
        1 => {
            conn.execute_batch(MIGRATE_V1_TO_V2)
                .context("升级到版本 2 失败")?;
            conn.execute_batch(MIGRATE_V2_TO_V3)
                .context("升级到版本 3 失败")?;
            conn.execute_batch("PRAGMA user_version = 3")
                .context("写入数据库版本失败")?;
        }
        2 => {
            conn.execute_batch(MIGRATE_V2_TO_V3)
                .context("升级到版本 3 失败")?;
            conn.execute_batch("PRAGMA user_version = 3")
                .context("写入数据库版本失败")?;
        }
        3 => {}
        other => anyhow::bail!("数据库版本 {other} 与当前程序不兼容"),
    }
    Ok(())
}

pub(in crate::db) fn tune(conn: &Connection, writer: bool) -> anyhow::Result<()> {
    conn.execute_batch(
        "PRAGMA foreign_keys = ON;
         PRAGMA busy_timeout = 5000;",
    )?;
    if writer {
        // 检查点之后把 WAL 收到 32MB 以内，避免日志文件把磁盘占用撑过上限。
        conn.execute_batch(&format!(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA journal_size_limit = {WAL_LIMIT_BYTES};"
        ))?;
    } else {
        conn.execute_batch("PRAGMA query_only = ON;")?;
    }
    Ok(())
}

pub(in crate::db) fn apply_page_cap(conn: &Connection, max_bytes: u64) -> anyhow::Result<()> {
    let page_size: i64 = conn
        .query_row("PRAGMA page_size", [], |row| row.get(0))
        .context("读取页大小失败")?;
    let page_size = page_size.max(1) as u64;
    let pages = (max_bytes / page_size).max(1);
    let applied: i64 = conn
        .query_row(&format!("PRAGMA max_page_count = {pages}"), [], |row| {
            row.get(0)
        })
        .context("设置数据库页数上限失败")?;
    if applied as u64 > pages {
        warn!(
            limit_pages = pages,
            applied, "数据库当前比上限大，后续写入会复用删出来的空页"
        );
    }
    Ok(())
}

pub(in crate::db) fn try_enable_incremental(conn: &Connection, path: &Path) -> anyhow::Result<()> {
    let mode: i64 = conn
        .query_row("PRAGMA auto_vacuum", [], |row| row.get(0))
        .context("读取页回收模式失败")?;
    if mode == 2 {
        return Ok(());
    }
    let size = stored_bytes(path);
    if size > RECLAIM_REWRITE_LIMIT {
        info!(
            bytes = size,
            "数据库较大，启动时不整库压缩；写满后删除最早的记录并复用空页"
        );
        return Ok(());
    }
    if let Err(err) = conn.execute_batch("PRAGMA auto_vacuum = INCREMENTAL; VACUUM;") {
        warn!("没能改成增量回收，写满后仍删除最早记录并复用空页: {err:#}");
    }
    conn.execute_batch("PRAGMA journal_mode = WAL;")
        .context("恢复 WAL 模式失败")?;
    Ok(())
}
