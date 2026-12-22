//! 把原始字节切成文本行，并记下每一行落在哪些 chunk 上。
//!
//! 行文本是给人看的有损 UTF-8。原始字节始终在 chunk 里。
//! `\n`、`\r\n` 和单独的 `\r` 都当作换行。`\r` 立刻结束当前行；
//! 如果下一个字节是 `\n`（包括下一个 chunk 的开头），把它吃掉，避免多出空行。

pub const MAX_LINE: usize = 16 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dir {
    Rx = 0,
    Tx = 1,
}

impl Dir {
    pub fn as_str(self) -> &'static str {
        match self {
            Dir::Rx => "rx",
            Dir::Tx => "tx",
        }
    }

    pub fn as_i64(self) -> i64 {
        self as i64
    }

    pub fn from_i64(v: i64) -> Self {
        if v == 1 {
            Dir::Tx
        } else {
            Dir::Rx
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Anchor {
    chunk_id: i64,
    off: i64,
    wall_ns: i64,
    mono_ns: i64,
}

#[derive(Clone, Debug)]
pub struct LineAssembler {
    dir: Dir,
    buf: Vec<u8>,
    start: Option<Anchor>,
    end: Option<Anchor>,
    swallow_lf: bool,
}

/// 一行已经结束。内容区间是 `[start_off, end_off)`，不含换行字节。
///
/// `end_wall_ns` 是这一行被认定结束的时刻，可能晚于最后一个内容字节。
/// `break_*` 是 `\n` 或 `\r` 那个字节；`broken` 表示没等到换行就被切开。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FinishedLine {
    pub dir: Dir,
    pub text: String,
    pub start_chunk_id: i64,
    pub end_chunk_id: i64,
    pub start_off: i64,
    pub end_off: i64,
    pub start_wall_ns: i64,
    pub end_wall_ns: i64,
    pub start_mono_ns: i64,
    pub end_mono_ns: i64,
    pub break_chunk_id: Option<i64>,
    pub break_off: Option<i64>,
    pub broken: bool,
}

impl LineAssembler {
    pub fn new(dir: Dir) -> Self {
        Self {
            dir,
            buf: Vec::new(),
            start: None,
            end: None,
            swallow_lf: false,
        }
    }

    pub fn push_chunk(
        &mut self,
        chunk_id: i64,
        wall_ns: i64,
        mono_ns: i64,
        data: &[u8],
    ) -> Vec<FinishedLine> {
        let mut out = Vec::new();
        let mut i = 0;
        while i < data.len() {
            if self.swallow_lf {
                self.swallow_lf = false;
                if data[i] == b'\n' {
                    i += 1;
                    continue;
                }
            }
            let here = Anchor {
                chunk_id,
                off: i as i64,
                wall_ns,
                mono_ns,
            };
            match data[i] {
                b'\n' => {
                    out.push(self.finish(false, Some(here), wall_ns, mono_ns));
                    i += 1;
                }
                b'\r' => {
                    out.push(self.finish(false, Some(here), wall_ns, mono_ns));
                    if i + 1 < data.len() && data[i + 1] == b'\n' {
                        i += 2;
                    } else {
                        if i + 1 == data.len() {
                            self.swallow_lf = true;
                        }
                        i += 1;
                    }
                }
                byte => {
                    self.push_content(byte, here);
                    i += 1;
                    if self.buf.len() >= MAX_LINE {
                        let end = self.end.expect("有内容就有结尾锚点");
                        out.push(self.finish(true, None, end.wall_ns, end.mono_ns));
                    }
                }
            }
        }
        out
    }

    pub fn flush_partial(&mut self, _wall_ns: i64, _mono_ns: i64) -> Option<FinishedLine> {
        self.swallow_lf = false;
        if self.buf.is_empty() {
            return None;
        }
        let end = self.end.expect("有内容就有结尾锚点");
        Some(self.finish(true, None, end.wall_ns, end.mono_ns))
    }

    fn push_content(&mut self, byte: u8, here: Anchor) {
        if self.start.is_none() {
            self.start = Some(here);
        }
        self.buf.push(byte);
        self.end = Some(here);
    }

    fn finish(
        &mut self,
        broken: bool,
        brk: Option<Anchor>,
        end_wall_ns: i64,
        end_mono_ns: i64,
    ) -> FinishedLine {
        let text = String::from_utf8_lossy(&self.buf).into_owned();
        let (start_chunk_id, start_off, start_wall_ns, start_mono_ns, end_chunk_id, end_off) =
            match (self.start, self.end) {
                (Some(start), Some(end)) => (
                    start.chunk_id,
                    start.off,
                    start.wall_ns,
                    start.mono_ns,
                    end.chunk_id,
                    end.off + 1,
                ),
                _ => {
                    let br = brk.unwrap_or(Anchor {
                        chunk_id: 0,
                        off: 0,
                        wall_ns: end_wall_ns,
                        mono_ns: end_mono_ns,
                    });
                    (
                        br.chunk_id,
                        br.off,
                        br.wall_ns,
                        br.mono_ns,
                        br.chunk_id,
                        br.off,
                    )
                }
            };
        self.buf.clear();
        self.start = None;
        self.end = None;
        FinishedLine {
            dir: self.dir,
            text,
            start_chunk_id,
            end_chunk_id,
            start_off,
            end_off,
            start_wall_ns,
            end_wall_ns,
            start_mono_ns,
            end_mono_ns,
            break_chunk_id: brk.map(|b| b.chunk_id),
            break_off: brk.map(|b| b.off),
            broken,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn push<'a>(
        asm: &'a mut LineAssembler,
        id: i64,
        wall: i64,
        data: &'a [u8],
    ) -> Vec<FinishedLine> {
        asm.push_chunk(id, wall, wall * 10, data)
    }

    #[test]
    fn splits_lf_crlf_and_bare_cr() {
        let mut asm = LineAssembler::new(Dir::Rx);
        let lines = push(&mut asm, 1, 10, b"a\r\nb\rc\n");
        let text: Vec<_> = lines.iter().map(|l| l.text.as_str()).collect();
        assert_eq!(text, ["a", "b", "c"]);
        assert!(lines.iter().all(|l| !l.broken));
        assert!(asm.flush_partial(99, 99).is_none());
    }

    #[test]
    fn cr_ends_immediately_and_later_lf_is_swallowed() {
        let mut asm = LineAssembler::new(Dir::Rx);
        let lines = push(&mut asm, 1, 100, b"hi\r");
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0].text, "hi");
        assert_eq!(lines[0].start_chunk_id, 1);
        assert_eq!(lines[0].end_chunk_id, 1);
        assert_eq!(lines[0].start_off, 0);
        assert_eq!(lines[0].end_off, 2);
        assert_eq!(lines[0].break_chunk_id, Some(1));
        assert_eq!(lines[0].break_off, Some(2));
        assert_eq!(lines[0].start_wall_ns, 100);
        assert_eq!(lines[0].end_wall_ns, 100);
        assert!(push(&mut asm, 2, 180, b"\nZ").is_empty());
        let rest = asm.flush_partial(200, 200).unwrap();
        assert_eq!(rest.text, "Z");
        assert!(rest.broken);
    }

    #[test]
    fn bare_cr_then_more_text() {
        let mut asm = LineAssembler::new(Dir::Tx);
        let lines = push(&mut asm, 4, 1, b"ab\r");
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0].text, "ab");
        assert_eq!(lines[0].dir, Dir::Tx);
        assert!(push(&mut asm, 5, 2, b"c").is_empty());
        let rest = asm.flush_partial(3, 3).unwrap();
        assert_eq!(rest.text, "c");
    }

    #[test]
    fn empty_line_and_split_payload() {
        let mut asm = LineAssembler::new(Dir::Rx);
        let lines = push(&mut asm, 1, 5, b"\nhel");
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0].text, "");
        assert_eq!(lines[0].start_off, 0);
        assert_eq!(lines[0].end_off, 0);
        let lines = push(&mut asm, 2, 8, b"lo\n");
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0].text, "hello");
        assert_eq!(lines[0].start_chunk_id, 1);
        assert_eq!(lines[0].start_off, 1);
        assert_eq!(lines[0].end_chunk_id, 2);
        assert_eq!(lines[0].end_off, 2);
        assert_eq!(lines[0].break_off, Some(2));
    }

    #[test]
    fn forced_split_keeps_the_tail() {
        let mut asm = LineAssembler::new(Dir::Rx);
        let data = vec![b'x'; MAX_LINE + 3];
        let lines = push(&mut asm, 9, 1, &data);
        assert_eq!(lines.len(), 1);
        assert!(lines[0].broken);
        assert_eq!(lines[0].text.len(), MAX_LINE);
        let rest = asm.flush_partial(2, 2).unwrap();
        assert_eq!(rest.text, "xxx");
        assert!(rest.broken);
    }
}
