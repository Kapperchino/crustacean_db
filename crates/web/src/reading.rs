use bytes::Bytes;
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};

use crate::{
    connection::{Connection, Network, PartialContent},
    encoding::checksum,
    faults::BAD_RESPONSE,
    message::{Expectation, Headers, Response},
};

const LINE_END: &[u8] = b"\r\n";
const PARTIAL: i32 = 206;

fn trimmed(text: &[u8]) -> &[u8] {
    let blank = |letter: &u8| *letter == b' ' || *letter == b'\t';
    let start = text.iter().position(|letter| !blank(letter));
    &text[start.unwrap_or(text.len())..]
}

fn leading_number(text: &[u8], radix: u32) -> i64 {
    let is_digit = |letter: &u8| (*letter as char).is_digit(radix);
    let text = trimmed(text);
    let digits = text.iter().take_while(|letter| is_digit(letter)).count();
    let digits = std::str::from_utf8(&text[..digits]).unwrap_or_default();
    match digits {
        "" => 0,
        digits => i64::from_str_radix(digits, radix).unwrap_or(i64::MAX),
    }
}

fn status_of(line: &[u8]) -> Option<i32> {
    let told = line.strip_prefix(b"HTTP/")?;
    let split = told.iter().position(|letter| *letter == b' ')?;
    let (version, status) = told.split_at(split);
    let version: f32 = std::str::from_utf8(version).ok()?.parse().ok()?;
    let status = trimmed(status);
    let is_status = version.is_finite() && status.first().is_some_and(u8::is_ascii_digit);
    is_status.then(|| leading_number(status, 10) as i32)
}

struct Header<'a> {
    name: &'a [u8],
    value: &'a [u8],
}

impl<'a> Header<'a> {
    fn parse(line: &'a [u8]) -> Option<Self> {
        let colon = line.iter().position(|letter| *letter == b':')?;
        let (name, rest) = (&line[..colon], &line[colon + 1..]);
        let value = trimmed(rest);
        let is_spaced = value.len() < rest.len();
        let is_whole = !name.is_empty() && is_spaced && !value.contains(&b'\r');
        is_whole.then_some(Self { name, value })
    }
}

pub struct Reader<N: Network> {
    network: N,
    connection: N::Connection,
    received: Vec<u8>,
    position: usize,
}

impl<N: Network> Reader<N> {
    pub fn new(network: N, connection: N::Connection) -> Self {
        Self {
            network,
            connection,
            received: Vec::new(),
            position: 0,
        }
    }

    pub async fn response(mut self, expectation: Expectation) -> Result<Response, Fault> {
        let status = status_of(&self.line().await?).ok_or(BAD_RESPONSE)?;
        let mut headers = Headers::default();
        self.headers(&mut headers).await?;
        let declared = headers
            .get("Content-Length")
            .map_or(-1, |told| leading_number(told, 10));
        let is_complete =
            expectation == Expectation::Headers && self.position == self.received.len();
        let is_chunked = headers
            .get("Transfer-Encoding")
            .is_some_and(|told| told == "chunked");
        let content = match (is_complete, declared, is_chunked) {
            (true, ..) => Bytes::new(),
            (false, 0.., _) => self.sized(declared as usize).await?,
            (false, _, true) => self.chunks(&mut headers).await?,
            (false, _, false) => Err(BAD_RESPONSE)?,
        };
        let bytes = match (is_complete, declared) {
            (false, ..0) => content.len() as i64,
            _ => declared,
        };
        self.check(status, &headers, &content)?;
        Ok(Response {
            status,
            headers,
            bytes,
            content,
        })
    }

    fn check(&self, status: i32, headers: &Headers, content: &Bytes) -> Result<(), Fault> {
        let is_trusted = content.is_empty()
            || status == PARTIAL && self.network.knobs().partial_content == PartialContent::Trusted;
        let is_intact = is_trusted
            || headers
                .get("Content-MD5")
                .is_none_or(|told| *told == checksum(content));
        is_intact.then_some(()).ok_or(BAD_RESPONSE)
    }

    async fn sized(&mut self, bytes: usize) -> Result<Bytes, Fault> {
        self.fill(bytes).await?;
        let content = self.received.split_off(self.position);
        (content.len() == bytes)
            .then(|| content.into())
            .ok_or(BAD_RESPONSE)
    }

    async fn chunks(&mut self, headers: &mut Headers) -> Result<Bytes, Fault> {
        let mut content = Vec::new();
        let mut bytes = leading_number(&self.line().await?, 16) as usize;
        while bytes > 0 {
            self.fill(bytes).await?;
            let end = self.position + bytes;
            content.extend_from_slice(&self.received[self.position..end]);
            self.position = end;
            let rest = self.line().await?;
            rest.is_empty().then_some(()).ok_or(BAD_RESPONSE)?;
            bytes = leading_number(&self.line().await?, 16) as usize;
        }
        self.headers(headers).await?;
        (self.position == self.received.len())
            .then(|| content.into())
            .ok_or(BAD_RESPONSE)
    }

    async fn headers(&mut self, headers: &mut Headers) -> Result<(), Fault> {
        let mut line = self.line().await?;
        while !line.is_empty() {
            let Header { name, value } = Header::parse(&line).ok_or(BAD_RESPONSE)?;
            headers.set(line.slice_ref(name), line.slice_ref(value));
            line = self.line().await?;
        }
        Ok(())
    }

    async fn line(&mut self) -> Result<Bytes, Fault> {
        let mut searched = self.position;
        let mut end = self.line_end(searched);
        while end.is_none() {
            searched = searched.max(self.received.len().saturating_sub(1));
            self.receive().await?;
            end = self.line_end(searched);
        }
        let end = end.ok_or_else(|| Fault::violated("a line has an end"))?;
        let line = Bytes::copy_from_slice(&self.received[self.position..end]);
        self.position = end + LINE_END.len();
        Ok(line)
    }

    fn line_end(&self, from: usize) -> Option<usize> {
        self.received[from..]
            .windows(LINE_END.len())
            .position(|letters| letters == LINE_END)
            .map(|found| from + found)
    }

    async fn fill(&mut self, bytes: usize) -> Result<(), Fault> {
        while self.received.len() - self.position < bytes {
            self.receive().await?;
        }
        Ok(())
    }

    async fn receive(&mut self) -> Result<(), Fault> {
        let limit = self.network.knobs().read_bytes;
        let mut received = self.connection.read(limit)?;
        while received.is_empty() {
            self.connection.readable().await?;
            let host = self.network.host();
            host.pause(0.0, Priority::READ_SOCKET).await?;
            received = self.connection.read(limit)?;
        }
        self.received.extend_from_slice(&received);
        Ok(())
    }
}
