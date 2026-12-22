//! 磁盘上限、WAL 收缩和从最早记录淘汰。

use std::path::{Path, PathBuf};

use anyhow::Context;
use rusqlite::{params, Connection};
use tracing::{info, warn};

use super::Db;

impl Db {
    /// 文件加上 WAL 到了上限，并且空页不够这次写入，就从最小的 `chunks.id` 开始删。
    pub(in crate::db) fn ensure_capacity(
        &self,
        conn: &mut Connection,
        incoming: u64,
    ) -> anyhow::Result<()> {
        let need = incoming.saturating_add(reserve_bytes(self.prune_bytes));
        for _ in 0..32 {
            let total = stored_bytes(&self.path);
            if total.saturating_add(incoming) < self.max_bytes {
                return Ok(());
            }
            let freelist = freelist_bytes(conn)?;
            let room = freelist.saturating_add(self.max_bytes.saturating_sub(total));
            if room >= need {
                return Ok(());
            }
            checkpoint_truncate(conn)?;
            let total = stored_bytes(&self.path);
            if total.saturating_add(incoming) < self.max_bytes {
                return Ok(());
            }
            let freelist = freelist_bytes(conn)?;
            let room = freelist.saturating_add(self.max_bytes.saturating_sub(total));
            if room >= need {
                return Ok(());
            }
            if self.prune_oldest(conn)? == 0 {
                warn!(
                    total,
                    incoming,
                    max_bytes = self.max_bytes,
                    "数据库已到上限，没有更早的记录可以删"
                );
                return Ok(());
            }
        }
        warn!(
            max_bytes = self.max_bytes,
            "连续清理后数据库仍然超过大小上限"
        );
        Ok(())
    }

    /// 删掉最早的一段原始字节，以及引用这些 chunk 的文本行。
    /// 已经结束、并且没有剩余字节的会话一并去掉。返回删掉的原始字节数。
    fn prune_oldest(&self, conn: &mut Connection) -> anyhow::Result<u64> {
        let total_payload: i64 = conn
            .query_row(
                "SELECT COALESCE(SUM(LENGTH(data)), 0) FROM chunks",
                [],
                |row| row.get(0),
            )
            .context("统计已存字节失败")?;
        let total_payload = total_payload.max(0) as u64;
        let protect = protect_bytes(self.max_bytes);
        if total_payload <= protect {
            return Ok(0);
        }
        let goal = self.prune_bytes.min(total_payload - protect);
        if goal == 0 {
            return Ok(0);
        }

        let (cutoff, removed) = {
            let mut stmt = conn.prepare(
                "SELECT id, LENGTH(data) FROM chunks WHERE id > ?1 ORDER BY id LIMIT 8000",
            )?;
            let mut last = 0i64;
            let mut sum = 0u64;
            let mut cutoff = None;
            loop {
                let batch: Vec<(i64, i64)> = {
                    let mapped = stmt.query_map(params![last], |row| {
                        Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
                    })?;
                    mapped.collect::<Result<Vec<_>, _>>()?
                };
                if batch.is_empty() {
                    break;
                }
                let mut stop = false;
                for (id, len) in batch {
                    let next = sum.saturating_add(len.max(0) as u64);
                    if total_payload.saturating_sub(next) < protect {
                        stop = true;
                        break;
                    }
                    last = id;
                    sum = next;
                    cutoff = Some(id);
                    if sum >= goal {
                        stop = true;
                        break;
                    }
                }
                if stop {
                    break;
                }
            }
            let Some(cutoff) = cutoff else {
                return Ok(0);
            };
            (cutoff, sum)
        };

        let tx = conn.transaction().context("开始清理事务失败")?;
        let deleted_lines = tx.execute(
            "DELETE FROM lines
             WHERE start_chunk_id <= ?1
                OR end_chunk_id <= ?1
                OR break_chunk_id <= ?1",
            params![cutoff],
        )?;
        let deleted_chunks = tx.execute("DELETE FROM chunks WHERE id <= ?1", params![cutoff])?;
        let deleted_sessions = tx.execute(
            "DELETE FROM sessions
             WHERE ended_wall_ns IS NOT NULL
               AND NOT EXISTS (
                   SELECT 1 FROM chunks WHERE chunks.session_id = sessions.id
               )",
            [],
        )?;
        tx.commit().context("提交清理事务失败")?;
        reclaim_free_pages(conn)?;
        info!(
            removed_bytes = removed,
            deleted_chunks,
            deleted_lines,
            deleted_sessions,
            max_bytes = self.max_bytes,
            "数据库达到大小上限，已从最早的记录删除一段"
        );
        Ok(removed)
    }
}

fn reclaim_free_pages(conn: &Connection) -> anyhow::Result<()> {
    checkpoint_truncate(conn)?;
    let mode: i64 = conn.query_row("PRAGMA auto_vacuum", [], |row| row.get(0))?;
    if mode != 2 {
        return Ok(());
    }
    if let Err(err) = conn.execute_batch("PRAGMA incremental_vacuum;") {
        warn!("回收数据库空页失败，后续写入会复用这些空页: {err:#}");
    }
    Ok(())
}

pub(in crate::db) fn stored_bytes(path: &Path) -> u64 {
    file_len(path) + file_len(&sidecar(path, "-wal")) + file_len(&sidecar(path, "-shm"))
}

fn file_len(path: &Path) -> u64 {
    std::fs::metadata(path).map(|meta| meta.len()).unwrap_or(0)
}

pub(in crate::db) fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

fn freelist_bytes(conn: &Connection) -> anyhow::Result<u64> {
    let page_size: i64 = conn.query_row("PRAGMA page_size", [], |row| row.get(0))?;
    let freelist: i64 = conn.query_row("PRAGMA freelist_count", [], |row| row.get(0))?;
    Ok((page_size.max(1) as u64).saturating_mul(freelist.max(0) as u64))
}

fn checkpoint_truncate(conn: &Connection) -> anyhow::Result<()> {
    let (busy, _, _): (i64, i64, i64) = conn
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .context("收缩 WAL 失败")?;
    if busy != 0 {
        warn!("WAL 正在被读取，这次没能把日志文件缩掉");
    }
    Ok(())
}

/// 已经顶到上限时，空页低于这个值才再删一段。库还小的时候按本次删除量缩小。
fn reserve_bytes(prune_bytes: u64) -> u64 {
    const RESERVE: u64 = 32 * 1024 * 1024;
    RESERVE.min(prune_bytes / 2).max(4096)
}

/// 最新这一小段不删。没写完的一行最长 16KB，chunk 编号落在这段里面。
fn protect_bytes(max_bytes: u64) -> u64 {
    const KEEP: u64 = 1024 * 1024;
    KEEP.min(max_bytes / 8).max(16 * 1024)
}
