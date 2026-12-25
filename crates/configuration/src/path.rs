use std::io::{Write, stderr};

use bytes::Bytes;
use crustacean_coordination::codec::Coded;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Setting},
};

const INVALID: Fault = Fault::genuine(ErrorCode::INVALID_CONFIG_PATH);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConfigPath(Vec<Bytes>);

impl ConfigPath {
    pub fn parse(text: &Bytes, host: &impl Host) -> Result<Self, Fault> {
        text.iter()
            .all(|letter| letter.is_ascii_alphanumeric() || matches!(letter, b'/' | b'-'))
            .then_some(())
            .ok_or_else(|| refused(text, host.setting()))?;
        let route = text.strip_suffix(b"/").unwrap_or(text);
        let classes = match text.is_empty() {
            true => Vec::new(),
            false => route
                .split(|letter| *letter == b'/')
                .map(Bytes::copy_from_slice)
                .collect(),
        };
        Ok(Self(classes))
    }

    pub fn classes(&self) -> &[Bytes] {
        &self.0
    }
}

fn refused(text: &Bytes, setting: Setting) -> Fault {
    match setting {
        Setting::Real => {
            let path = String::from_utf8_lossy(text);
            drop(writeln!(
                stderr(),
                "WARNING: Invalid configuration path: `{path}'"
            ));
        }
        Setting::Simulated => {}
    }
    INVALID
}

impl Coded for ConfigPath {
    fn write(&self, output: &mut Vec<u8>) {
        self.0.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Vec::read(input).map(Self)
    }
}
