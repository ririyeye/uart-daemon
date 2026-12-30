//! 按会话或设备组装网页重连时的最近一段记录。

use super::{App, Backlog, BacklogTarget};
use crate::db::{clamp_tail_bytes, TAIL_LINES};

impl App {
    pub fn load_backlog(&self, target: BacklogTarget, max_bytes: usize) -> anyhow::Result<Backlog> {
        let mut backlog = match target {
            BacklogTarget::Session(id) => self.load_session_backlog(id, max_bytes)?,
            BacklogTarget::Device(device) => self.load_device_backlog(&device, max_bytes)?,
            BacklogTarget::Latest => match self.latest_device()? {
                Some(device) => self.load_device_backlog(&device, max_bytes)?,
                None => self.empty_backlog(None),
            },
        };
        backlog.active_sessions = self.snapshot_active_sessions()?;
        Ok(backlog)
    }

    fn latest_device(&self) -> anyhow::Result<Option<String>> {
        if let Some(device) = self.active_device() {
            return Ok(Some(device));
        }
        if let Some(saved) = self.inner.db.load_last_port()? {
            return Ok(Some(saved.device));
        }
        if let Some(id) = self.inner.db.latest_id()? {
            if let Some(row) = self.inner.db.session(id)? {
                return Ok(Some(row.device));
            }
        }
        Ok(None)
    }

    fn load_device_backlog(&self, device: &str, max_bytes: usize) -> anyhow::Result<Backlog> {
        let (active_id, stats) = self.active_capture_for_device(device);
        let active_session = match active_id {
            Some(id) => self.inner.db.session(id)?,
            None => None,
        };
        let live = active_session.is_some();
        let session = if live {
            active_session.clone()
        } else {
            self.inner.db.latest_session_for_device(device)?
        };
        // If another client reopens the port while we are reading, a newer session
        // must never appear in the prefix before this session.
        let history = if let Some(id) = active_id.filter(|_| live) {
            self.inner
                .db
                .prior_session_lines(device, id, crate::db::HISTORY_LINES)?
        } else {
            self.inner
                .db
                .history_lines(device, None, None, crate::db::HISTORY_LINES)?
        };
        let (chunks, lines, base_offset, truncated, rx_bytes, tx_bytes, last_rx) = if live {
            let session_id = active_id.expect("live 时有会话");
            let window = self
                .inner
                .db
                .tail_chunks(session_id, clamp_tail_bytes(Some(max_bytes)))?;
            let lines = self
                .inner
                .db
                .session_lines_before(session_id, None, TAIL_LINES)?;
            let (rx_bytes, tx_bytes, last_rx) = stats.map(|stats| stats.snapshot()).unwrap_or((
                active_session
                    .as_ref()
                    .map(|row| row.rx_bytes.max(0) as u64)
                    .unwrap_or(0),
                active_session
                    .as_ref()
                    .map(|row| row.tx_bytes.max(0) as u64)
                    .unwrap_or(0),
                None,
            ));
            (
                window.chunks,
                lines,
                window.base_offset,
                window.truncated,
                rx_bytes,
                tx_bytes,
                last_rx,
            )
        } else {
            (
                Vec::new(),
                crate::db::HistoryPage {
                    lines: Vec::new(),
                    has_more: false,
                },
                0,
                false,
                session.as_ref().map_or(0, |row| row.rx_bytes.max(0) as u64),
                session.as_ref().map_or(0, |row| row.tx_bytes.max(0) as u64),
                None,
            )
        };
        Ok(Backlog {
            session,
            active_session_id: active_id.filter(|_| live),
            active_sessions: Vec::new(),
            device: Some(device.to_string()),
            show_marker: live,
            history_lines: history.lines,
            history_has_more: history.has_more,
            chunks,
            lines_have_more: lines.has_more,
            lines: lines.lines,
            base_offset,
            truncated,
            rx_bytes,
            tx_bytes,
            last_rx_wall_ns: last_rx,
        })
    }

    fn load_session_backlog(&self, session_id: i64, max_bytes: usize) -> anyhow::Result<Backlog> {
        let stats = self.active_capture_for_session(session_id);
        let Some(session) = self.inner.db.session(session_id)? else {
            anyhow::bail!("会话 {session_id} 不存在");
        };
        let window = self
            .inner
            .db
            .tail_chunks(session_id, clamp_tail_bytes(Some(max_bytes)))?;
        let lines = self
            .inner
            .db
            .session_lines_before(session_id, None, TAIL_LINES)?;
        let live = stats.is_some();
        let (rx_bytes, tx_bytes, last_rx_wall_ns) = if let Some(stats) = stats {
            stats.snapshot()
        } else {
            (
                session.rx_bytes.max(0) as u64,
                session.tx_bytes.max(0) as u64,
                None,
            )
        };
        Ok(Backlog {
            device: Some(session.device.clone()),
            show_marker: false,
            history_lines: Vec::new(),
            history_has_more: false,
            session: Some(session),
            active_session_id: live.then_some(session_id),
            active_sessions: Vec::new(),
            chunks: window.chunks,
            lines_have_more: lines.has_more,
            lines: lines.lines,
            base_offset: window.base_offset,
            truncated: window.truncated,
            rx_bytes,
            tx_bytes,
            last_rx_wall_ns,
        })
    }

    fn empty_backlog(&self, active_id: Option<i64>) -> Backlog {
        Backlog {
            session: None,
            active_session_id: active_id,
            active_sessions: Vec::new(),
            device: None,
            show_marker: false,
            history_lines: Vec::new(),
            history_has_more: false,
            chunks: Vec::new(),
            lines_have_more: false,
            lines: Vec::new(),
            base_offset: 0,
            truncated: false,
            rx_bytes: 0,
            tx_bytes: 0,
            last_rx_wall_ns: None,
        }
    }
}
