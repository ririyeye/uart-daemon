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
        let mut pruned_any = false;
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
            let busy = checkpoint_truncate(conn)?;
            let total = stored_bytes(&self.path);
            if total.saturating_add(incoming) < self.max_bytes {
                return Ok(());
            }
            let freelist = freelist_bytes(conn)?;
            let room = freelist.saturating_add(self.max_bytes.saturating_sub(total));
            if room >= need {
                return Ok(());
            }
            if busy && pruned_any {
                warn!(
                    total,
                    max_bytes = self.max_bytes,
                    "WAL 正在被读取，暂缓继续淘汰，待读查询结束后自动收缩"
                );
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
            pruned_any = true;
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
        let protect = protect_bytes(self.max_bytes);
        let Some(protect_first_id) = find_protect_boundary(conn, protect)? else {
            return Ok(0);
        };
        let goal = self.prune_bytes;
        if goal == 0 {
            return Ok(0);
        }

        let (cutoff, removed) = {
            let mut stmt = conn.prepare(
                "SELECT id, LENGTH(data) FROM chunks
                 WHERE id > ?1 AND id < ?2
                 ORDER BY id LIMIT 8000",
            )?;
            let mut last = 0i64;
            let mut sum = 0u64;
            let mut cutoff = None;
            loop {
                let batch: Vec<(i64, i64)> = {
                    let mapped = stmt.query_map(params![last, protect_first_id], |row| {
                        Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
                    })?;
                    mapped.collect::<Result<Vec<_>, _>>()?
                };
                if batch.is_empty() {
                    break;
                }
                let mut stop = false;
                for (id, len) in batch {
                    last = id;
                    sum = sum.saturating_add(len.max(0) as u64);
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
        // 行构造保证 start_chunk_id <= end_chunk_id <= break_chunk_id，按 start_chunk_id 走索引删除即可。
        let deleted_lines = tx.execute(
            "DELETE FROM lines WHERE start_chunk_id <= ?1",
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

/// 从最新记录倒扫，找出至少覆盖 `protect` 字节的最早受保护 chunk id。
/// 只触碰尾部数据，避免全表 `SUM(LENGTH(data))` 扫描。
fn find_protect_boundary(conn: &Connection, protect: u64) -> anyhow::Result<Option<i64>> {
    let mut stmt = conn.prepare(
        "SELECT id, LENGTH(data) FROM chunks
         WHERE id < ?1
         ORDER BY id DESC LIMIT 1024",
    )?;
    let mut cursor = i64::MAX;
    let mut kept = 0u64;
    loop {
        let batch: Vec<(i64, i64)> = {
            let mapped = stmt.query_map(params![cursor], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
            })?;
            mapped.collect::<Result<Vec<_>, _>>()?
        };
        if batch.is_empty() {
            return Ok(None);
        }
        for (id, len) in batch {
            cursor = id;
            kept = kept.saturating_add(len.max(0) as u64);
            if kept >= protect {
                return Ok(Some(id));
            }
        }
    }
}

fn reclaim_free_pages(conn: &Connection) -> anyhow::Result<()> {
    let _ = checkpoint_truncate(conn)?;
    let mode: i64 = conn.query_row("PRAGMA auto_vacuum", [], |row| row.get(0))?;
    if mode != 2 {
        return Ok(());
    }
    const STEP_PAGES: i64 = 4096;
    let mut prev_free: i64 = conn.query_row("PRAGMA freelist_count", [], |row| row.get(0))?;
    for _ in 0..512 {
        if prev_free <= 0 {
            break;
        }
        if let Err(err) = conn.execute_batch(&format!("PRAGMA incremental_vacuum({STEP_PAGES});")) {
            warn!("回收数据库空页失败，后续写入会复用这些空页: {err:#}");
            break;
        }
        let now_free: i64 = conn.query_row("PRAGMA freelist_count", [], |row| row.get(0))?;
        if now_free >= prev_free {
            break;
        }
        prev_free = now_free;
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

fn checkpoint_truncate(conn: &Connection) -> anyhow::Result<bool> {
    // 检查点时缩短 busy_timeout，避免慢读查询把写库线程堵死 5 秒。
    let _ = conn.execute_batch("PRAGMA busy_timeout = 250;");
    let res = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, i64>(2)?,
        ))
    });
    let _ = conn.execute_batch("PRAGMA busy_timeout = 5000;");
    let (busy, _, _) = res.context("收缩 WAL 失败")?;
    if busy != 0 {
        warn!("WAL 正在被读取，这次没能把日志文件缩掉");
    }
    Ok(busy != 0)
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
