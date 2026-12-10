use std::sync::Arc;

use crate::db::{LineRow, SessionRow};
use crate::linebuf::Dir;

#[derive(Clone, Debug)]
pub struct ChunkMsg {
    pub id: i64,
    pub session_id: i64,
    pub dir: Dir,
    pub ts_wall_ns: i64,
    pub ts_mono_ns: i64,
    pub data: Arc<[u8]>,
    pub source: Option<Arc<str>>,
}

#[derive(Clone, Debug)]
pub struct LinesMsg {
    pub session_id: i64,
    pub lines: Vec<LineRow>,
}

#[derive(Clone, Debug)]
pub struct SessionNote {
    pub active: bool,
    pub session: Option<SessionRow>,
    pub error: Option<String>,
}

#[derive(Clone, Debug)]
pub enum LiveEvent {
    Chunk(Arc<ChunkMsg>),
    Lines(Arc<LinesMsg>),
    Session(Arc<SessionNote>),
    Ports,
}
