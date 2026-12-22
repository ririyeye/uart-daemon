//! SQLite 是事后还原的依据。顺序以 `id` 为准。
//!
//! - `chunks`：一次 `read` / `write` 的原始字节。时间是用户态拿到这一批字节的时刻，
//!   不是每个 bit 的线路时间。`ts_wall_ns` 给人看，`ts_mono_ns` 量间隔。
//! - `lines`：从 chunk 切出来的文本索引。`text` 是有损 UTF-8。
//!   内容字节是 `[start_off, end_off)`，不含换行；`break_*` 指向 `\n` 或 `\r`。
//!   同一行可以跨多个 chunk。用 [`reconstruct_line`] 能把原文切回来。
//! - 库文件加上 WAL 超过上限时（默认 [`MAX_DB_BYTES`]），按 `chunks.id` 从最早的记录删掉约
//!   [`PRUNE_BYTES`] 的原始字节，并删掉指向这些字节的文本行。写入不中断。

mod chunks;
mod history;
mod map;
mod prune;
mod query;
mod saved;
mod schema;
mod types;
mod write;

use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use anyhow::Context;
use rusqlite::Connection;

use schema::{apply_page_cap, migrate, try_enable_incremental, tune};

#[allow(unused_imports)]
pub use types::{
    clamp_tail_bytes, prune_bytes_for, reconstruct_line, ChunkRow, ChunkWindow, Committed,
    HistoryPage, LineRow, SavedPort, SeekPage, SessionRow, DEFAULT_TAIL_BYTES, HISTORY_LINES,
    MAX_DB_BYTES, MAX_TAIL_BYTES, PRUNE_BYTES, TAIL_LINES,
};

pub struct Db {
    writer: Mutex<Connection>,
    reader: Mutex<Connection>,
    path: PathBuf,
    max_bytes: u64,
    prune_bytes: u64,
}

impl Db {
    pub fn open_max(path: &Path, max_bytes: u64) -> anyhow::Result<Self> {
        Self::open_limited(path, max_bytes, prune_bytes_for(max_bytes))
    }

    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    pub fn prune_bytes(&self) -> u64 {
        self.prune_bytes
    }

    fn open_limited(path: &Path, max_bytes: u64, prune_bytes: u64) -> anyhow::Result<Self> {
        if max_bytes < 64 * 1024 {
            anyhow::bail!("数据库上限至少为 64KB");
        }
        if prune_bytes == 0 || prune_bytes >= max_bytes {
            anyhow::bail!("每次删除的大小必须小于数据库上限");
        }
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)
                    .with_context(|| format!("创建数据库目录失败: {}", parent.display()))?;
            }
        }
        let new_file = std::fs::metadata(path)
            .map(|meta| meta.len() == 0)
            .unwrap_or(true);
        let writer = Connection::open(path)
            .with_context(|| format!("打开数据库失败: {}", path.display()))?;
        // 必须在第一笔写入之前设置，已经有数据的库改由 try_enable_incremental 处理。
        if new_file {
            writer
                .execute_batch("PRAGMA auto_vacuum = INCREMENTAL;")
                .context("设置增量回收失败")?;
        }
        tune(&writer, true)?;
        let version: i64 = writer
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .context("读取数据库版本失败")?;
        migrate(&writer, version).with_context(|| format!("升级数据库失败: {}", path.display()))?;
        try_enable_incremental(&writer, path)?;
        apply_page_cap(&writer, max_bytes)?;
        let reader = Connection::open(path)
            .with_context(|| format!("打开数据库失败: {}", path.display()))?;
        tune(&reader, false)?;
        let db = Self {
            writer: Mutex::new(writer),
            reader: Mutex::new(reader),
            path: path.to_path_buf(),
            max_bytes,
            prune_bytes,
        };
        {
            let mut conn = db.writer();
            db.ensure_capacity(&mut conn, 0)?;
        }
        Ok(db)
    }

    fn writer(&self) -> MutexGuard<'_, Connection> {
        self.writer.lock().unwrap_or_else(|err| err.into_inner())
    }

    fn reader(&self) -> MutexGuard<'_, Connection> {
        self.reader.lock().unwrap_or_else(|err| err.into_inner())
    }
}

#[cfg(test)]
pub(crate) struct TempDb {
    pub db: std::sync::Arc<Db>,
    // Rust 按字段声明顺序析构。Windows 需要先关闭 SQLite 再删除文件。
    _files: TempDbFiles,
}

#[cfg(test)]
struct TempDbFiles(PathBuf);

#[cfg(test)]
pub(crate) fn temp_db() -> TempDb {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!("uart-daemon-{}-{n}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let db = std::sync::Arc::new(Db::open_max(&path, MAX_DB_BYTES).expect("temp db"));
    TempDb {
        db,
        _files: TempDbFiles(path),
    }
}

#[cfg(test)]
pub(crate) fn temp_db_limited(max_bytes: u64, prune_bytes: u64) -> TempDb {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let path =
        std::env::temp_dir().join(format!("uart-daemon-limit-{}-{n}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let db = std::sync::Arc::new(Db::open_limited(&path, max_bytes, prune_bytes).expect("temp db"));
    TempDb {
        db,
        _files: TempDbFiles(path),
    }
}

#[cfg(test)]
impl Drop for TempDbFiles {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
        let _ = std::fs::remove_file(prune::sidecar(&self.0, "-wal"));
        let _ = std::fs::remove_file(prune::sidecar(&self.0, "-shm"));
    }
}

#[cfg(test)]
mod tests;
