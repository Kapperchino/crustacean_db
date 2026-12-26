use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;

use crate::session::Session;

pub const REFUSED: Fault = Fault::genuine(ErrorCode::SPECIAL_KEYS_API_FAILURE);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Remedy {
    Retry,
    Nothing,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal(Vec<u8>);

fn escaped(text: &[u8]) -> Vec<u8> {
    let escape = |byte: &u8| match byte {
        b'"' => b"\\\"".to_vec(),
        b'\\' => b"\\\\".to_vec(),
        0x08 => b"\\b".to_vec(),
        0x0c => b"\\f".to_vec(),
        b'\n' => b"\\n".to_vec(),
        b'\r' => b"\\r".to_vec(),
        b'\t' => b"\\t".to_vec(),
        byte => vec![*byte],
    };
    text.iter().flat_map(escape).collect()
}

impl Refusal {
    pub fn new(remedy: Remedy, command: &str, message: impl AsRef<[u8]>) -> Self {
        let retriable = remedy == Remedy::Retry;
        let head = format!(r#"{{"command":"{command}","message":""#);
        let tail = format!(r#"","retriable":{retriable}}}"#);
        let message = escaped(message.as_ref());
        Self([head.as_bytes(), &message, tail.as_bytes()].concat())
    }

    pub fn of(command: &str, message: impl AsRef<[u8]>) -> Self {
        Self::new(Remedy::Nothing, command, message)
    }

    pub fn text(&self) -> &[u8] {
        &self.0
    }

    pub fn raise(&self, session: &impl Session) -> Fault {
        session.complain(self.text());
        REFUSED
    }
}

pub type Verdict = Result<Option<Refusal>, Fault>;
