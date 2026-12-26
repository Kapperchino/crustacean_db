use bytes::Bytes;
use crustacean_core::error::ErrorCode;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterKey {
    pub text: Bytes,
    pub description: Bytes,
}

impl TryFrom<&[u8]> for ClusterKey {
    type Error = ErrorCode;

    fn try_from(text: &[u8]) -> Result<Self, ErrorCode> {
        let is_described = |byte: &u8| byte.is_ascii_alphanumeric() || *byte == b'_';
        let mut parts = text.splitn(2, |byte| *byte == b':');
        let description = parts.next().unwrap_or_default();
        parts
            .next()
            .filter(|id| id.iter().all(u8::is_ascii_alphanumeric))
            .filter(|_| description.iter().all(is_described))
            .map(|_| Self {
                text: Bytes::copy_from_slice(text),
                description: Bytes::copy_from_slice(description),
            })
            .ok_or(ErrorCode::CONNECTION_STRING_INVALID)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Connection {
    pub key: ClusterKey,
    pub coordinators: Vec<Bytes>,
}

pub fn connection_text(key: &[u8], coordinators: &[&[u8]]) -> Vec<u8> {
    [key, &coordinators.join(&b',')].join(&b'@')
}

fn without_comments(text: &[u8]) -> Vec<u8> {
    text.split(|byte| matches!(byte, b'\n' | b'\r'))
        .flat_map(|line| line.iter().take_while(|byte| **byte != b'#'))
        .filter(|byte| !matches!(byte, b' ' | b'\t'))
        .copied()
        .collect()
}

impl TryFrom<&[u8]> for Connection {
    type Error = ErrorCode;

    fn try_from(text: &[u8]) -> Result<Self, ErrorCode> {
        let trimmed = without_comments(text);
        let mut parts = trimmed.splitn(2, |byte| *byte == b'@');
        let key = parts.next().unwrap_or_default();
        let coordinators = parts.next().ok_or(ErrorCode::CONNECTION_STRING_INVALID)?;
        Ok(Self {
            key: ClusterKey::try_from(key)?,
            coordinators: coordinators
                .split(|byte| *byte == b',')
                .map(Bytes::copy_from_slice)
                .collect(),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rotation {
    pub current: usize,
    pub connected: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Round {
    Continues,
    Exhausted,
}

impl Rotation {
    pub fn succeed(&mut self) {
        self.connected = self.current;
    }

    pub fn advance(&mut self, coordinators: usize) -> Round {
        self.current = (self.current + 1) % coordinators;
        match self.current == self.connected {
            true => Round::Exhausted,
            false => Round::Continues,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(text: &str) -> Result<Connection, ErrorCode> {
        Connection::try_from(text.as_bytes())
    }

    #[test]
    fn comments_and_spaces_are_ignored() {
        let text = "#start\n desc_1:id2@1.1.1.1:34534 ,\t[::1]:12:tls#rest\r\n# asdf ##";
        let connection = read(text).unwrap();
        assert_eq!(connection.key.text, "desc_1:id2");
        assert_eq!(connection.key.description, "desc_1");
        assert_eq!(connection.coordinators, ["1.1.1.1:34534", "[::1]:12:tls"]);
    }

    #[test]
    fn a_connection_is_written_as_it_is_read() {
        let written = connection_text(b"a:b", &[b"1.1.1.1:1", b"host:2"]);
        assert_eq!(written, b"a:b@1.1.1.1:1,host:2");
        assert_eq!(connection_text(b"", &[]), b"@");
    }

    #[test]
    fn malformed_keys_are_refused() {
        let refused = [
            "a:b",
            "ab@1.1.1.1:1",
            "a-b:c@1.1.1.1:1",
            "a:b_c@h:1",
            "a:b:c@h:1",
        ];
        refused.into_iter().for_each(|text| {
            assert_eq!(read(text), Err(ErrorCode::CONNECTION_STRING_INVALID));
        });
        assert_eq!(read("a:b@h:1,").unwrap().coordinators, ["h:1", ""]);
    }

    #[test]
    fn a_round_ends_at_the_last_coordinator_that_answered() {
        let mut rotation = Rotation {
            current: 0,
            connected: 0,
        };
        assert_eq!(rotation.advance(3), Round::Continues);
        rotation.succeed();
        assert_eq!(rotation.advance(3), Round::Continues);
        assert_eq!(rotation.advance(3), Round::Continues);
        assert_eq!(rotation.advance(3), Round::Exhausted);
    }
}
