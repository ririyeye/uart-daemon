#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PortConfig {
    pub device: String,
    pub baud: u32,
    pub data_bits: u8,
    pub parity: String,
    pub stop_bits: String,
    pub flow: String,
    pub dtr: bool,
    pub rts: bool,
    pub exclusive: bool,
}

impl PortConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.device.is_empty()
            || self.device.contains('\0')
            || self.device.contains('\n')
            || self.device.len() > 512
        {
            return Err("串口路径无效".into());
        }
        #[cfg(windows)]
        if !self.exclusive {
            return Err("Windows COM 串口只支持独占打开，不支持共享模式".into());
        }
        if self.baud == 0 || self.baud > 12_000_000 {
            return Err("波特率超出范围".into());
        }
        if !matches!(self.data_bits, 5 | 6 | 7 | 8) {
            return Err("数据位只支持 5/6/7/8".into());
        }
        if !matches!(self.parity.as_str(), "none" | "odd" | "even") {
            return Err("校验只支持 none/odd/even".into());
        }
        if !matches!(self.stop_bits.as_str(), "1" | "2") {
            return Err("停止位只支持 1 或 2".into());
        }
        if !matches!(self.flow.as_str(), "none" | "hardware" | "software") {
            return Err("流控只支持 none/hardware/software".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok() -> PortConfig {
        PortConfig {
            device: "/dev/ttyUSB0".into(),
            baud: 115200,
            data_bits: 8,
            parity: "none".into(),
            stop_bits: "1".into(),
            flow: "none".into(),
            dtr: false,
            rts: false,
            exclusive: true,
        }
    }

    #[test]
    fn rejects_bad_frame() {
        let mut cfg = ok();
        cfg.baud = 0;
        assert!(cfg.validate().is_err());
        cfg = ok();
        cfg.parity = "mark".into();
        assert!(cfg.validate().is_err());
        cfg = ok();
        cfg.stop_bits = "1.5".into();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn shared_access_is_unix_only() {
        let mut cfg = ok();
        cfg.exclusive = false;
        assert_eq!(cfg.validate().is_ok(), cfg!(unix));
    }
}
