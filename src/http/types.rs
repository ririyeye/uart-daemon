//! 请求体、查询参数和共用解析。

use base64::Engine;
use serde::Deserialize;

use super::error::ApiError;
use crate::config::PortConfig;

pub(in crate::http) const LLM_DEFAULT_DEVICE: &str = if cfg!(windows) {
    "COM1"
} else {
    "/dev/ttyUSB0"
};

#[derive(Deserialize)]
pub(in crate::http) struct CloseQuery {
    pub session_id: Option<i64>,
    pub device: Option<String>,
}

#[derive(Deserialize, Default)]
pub(in crate::http) struct SessionQuery {
    pub device: Option<String>,
    pub session_id: Option<i64>,
}

#[derive(Deserialize, Default)]
pub(in crate::http) struct LlmStop {
    pub(in crate::http) device: Option<String>,
    pub(in crate::http) session_id: Option<i64>,
}

pub(in crate::http) fn parse_ns(value: &str) -> Result<i64, ApiError> {
    value
        .parse()
        .map_err(|_| ApiError::bad(format!("时间戳无效: {value}")))
}

pub(in crate::http) fn decode_b64(value: &str) -> Result<Vec<u8>, String> {
    base64::engine::general_purpose::STANDARD
        .decode(value.trim())
        .map_err(|_| "base64 无效".to_string())
}

#[derive(Deserialize)]
pub(in crate::http) struct LlmStart {
    pub(in crate::http) device: Option<String>,
    #[serde(default = "default_baud")]
    pub(in crate::http) baud: u32,
    #[serde(default = "default_bits")]
    pub(in crate::http) data_bits: u8,
    #[serde(default = "default_parity")]
    pub(in crate::http) parity: String,
    #[serde(default = "default_stop")]
    pub(in crate::http) stop_bits: String,
    #[serde(default = "default_flow")]
    pub(in crate::http) flow: String,
    #[serde(default)]
    pub(in crate::http) dtr: bool,
    #[serde(default)]
    pub(in crate::http) rts: bool,
    #[serde(default = "default_true")]
    pub(in crate::http) exclusive: bool,
}

#[derive(Deserialize)]
pub(in crate::http) struct LlmSend {
    pub(in crate::http) device: Option<String>,
    pub(in crate::http) session_id: Option<i64>,
    pub(in crate::http) command: Option<String>,
    pub(in crate::http) text: Option<String>,
    pub(in crate::http) b64: Option<String>,
    #[serde(default = "default_cr")]
    pub(in crate::http) eol: String,
    pub(in crate::http) wait_ms: Option<u64>,
    pub(in crate::http) n: Option<usize>,
}

#[derive(Deserialize)]
pub(in crate::http) struct LlmReadQuery {
    pub(in crate::http) n: Option<usize>,
    pub(in crate::http) limit: Option<usize>,
    pub(in crate::http) device: Option<String>,
    pub(in crate::http) session_id: Option<i64>,
    pub(in crate::http) before_id: Option<i64>,
}

pub(in crate::http) fn default_cr() -> String {
    "cr".into()
}

#[derive(Deserialize)]
pub(in crate::http) struct OpenBody {
    pub(in crate::http) device: String,
    #[serde(default = "default_baud")]
    pub(in crate::http) baud: u32,
    #[serde(default = "default_bits")]
    pub(in crate::http) data_bits: u8,
    #[serde(default = "default_parity")]
    pub(in crate::http) parity: String,
    #[serde(default = "default_stop")]
    pub(in crate::http) stop_bits: String,
    #[serde(default = "default_flow")]
    pub(in crate::http) flow: String,
    #[serde(default)]
    pub(in crate::http) dtr: bool,
    #[serde(default)]
    pub(in crate::http) rts: bool,
    #[serde(default = "default_true")]
    pub(in crate::http) exclusive: bool,
}

impl OpenBody {
    pub(in crate::http) fn into_config(self) -> Result<PortConfig, ApiError> {
        let cfg = PortConfig {
            device: self.device,
            baud: self.baud,
            data_bits: self.data_bits,
            parity: self.parity,
            stop_bits: self.stop_bits,
            flow: self.flow,
            dtr: self.dtr,
            rts: self.rts,
            exclusive: self.exclusive,
        };
        cfg.validate().map_err(ApiError::bad)?;
        Ok(cfg)
    }
}

#[derive(Deserialize)]
pub(in crate::http) struct WriteBody {
    pub(in crate::http) device: Option<String>,
    pub(in crate::http) session_id: Option<i64>,
    pub(in crate::http) text: Option<String>,
    pub(in crate::http) b64: Option<String>,
    pub(in crate::http) source: Option<String>,
}

impl WriteBody {
    pub(in crate::http) fn decode(&self) -> Result<Vec<u8>, ApiError> {
        match (&self.text, &self.b64) {
            (Some(_), Some(_)) => Err(ApiError::bad("text 和 b64 只能填一个")),
            (Some(text), None) => Ok(text.as_bytes().to_vec()),
            (None, Some(b64)) => decode_b64(b64).map_err(ApiError::bad),
            (None, None) => Err(ApiError::bad("需要 text 或 b64")),
        }
    }
}

#[derive(Deserialize)]
pub(in crate::http) struct ClientMsg {
    pub(in crate::http) t: String,
    pub(in crate::http) request_id: Option<u64>,
    pub(in crate::http) device: Option<String>,
    pub(in crate::http) session_id: Option<i64>,
    pub(in crate::http) max_bytes: Option<usize>,
    pub(in crate::http) text: Option<String>,
    pub(in crate::http) b64: Option<String>,
}

#[derive(Deserialize)]
pub(in crate::http) struct LimitQuery {
    pub(in crate::http) limit: Option<usize>,
}

#[derive(Deserialize)]
pub(in crate::http) struct ChunkQuery {
    pub(in crate::http) session_id: i64,
    pub(in crate::http) before_id: Option<i64>,
    pub(in crate::http) after_id: Option<i64>,
    pub(in crate::http) from: Option<String>,
    pub(in crate::http) max_bytes: Option<usize>,
    pub(in crate::http) from_ns: Option<String>,
    pub(in crate::http) to_ns: Option<String>,
}

#[derive(Deserialize)]
pub(in crate::http) struct LineQuery {
    pub(in crate::http) session_id: Option<i64>,
    pub(in crate::http) device: Option<String>,
    pub(in crate::http) before_id: Option<i64>,
    pub(in crate::http) after_id: Option<i64>,
    pub(in crate::http) skip: Option<usize>,
    pub(in crate::http) from: Option<String>,
    pub(in crate::http) exclude_session: Option<i64>,
    pub(in crate::http) limit: Option<usize>,
    pub(in crate::http) total: Option<bool>,
    pub(in crate::http) from_ns: Option<String>,
    pub(in crate::http) to_ns: Option<String>,
}

pub(in crate::http) fn default_baud() -> u32 {
    115200
}
pub(in crate::http) fn default_bits() -> u8 {
    8
}
pub(in crate::http) fn default_parity() -> String {
    "none".into()
}
pub(in crate::http) fn default_stop() -> String {
    "1".into()
}
pub(in crate::http) fn default_flow() -> String {
    "none".into()
}
pub(in crate::http) fn default_true() -> bool {
    true
}
