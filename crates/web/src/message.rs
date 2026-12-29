use std::{cmp::Ordering, collections::BTreeMap, fmt};

use bytes::Bytes;

#[derive(Clone, Debug)]
struct Name(Bytes);

impl Name {
    fn folded(&self) -> impl Iterator<Item = u8> {
        self.0.iter().map(u8::to_ascii_lowercase)
    }
}

impl Ord for Name {
    fn cmp(&self, other: &Self) -> Ordering {
        self.folded().cmp(other.folded())
    }
}

impl PartialOrd for Name {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Name {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Name {}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Headers(BTreeMap<Name, Bytes>);

impl Headers {
    pub fn set(&mut self, name: impl Into<Bytes>, value: impl Into<Bytes>) {
        self.0.insert(Name(name.into()), value.into());
    }

    pub fn append(&mut self, name: impl Into<Bytes>, value: impl Into<Bytes>) {
        let (name, value) = (Name(name.into()), value.into());
        let joined = match self.0.get(&name) {
            Some(known) if !known.is_empty() => [known.as_ref(), &value].join(&b","[..]).into(),
            _ => value,
        };
        self.0.insert(name, joined);
    }

    pub fn get(&self, name: &'static str) -> Option<&Bytes> {
        self.0.get(&Name(Bytes::from_static(name.as_bytes())))
    }

    pub fn find(&self, name: &Bytes) -> Option<&Bytes> {
        self.0.get(&Name(name.clone()))
    }

    pub fn iter(&self) -> impl Iterator<Item = (&Bytes, &Bytes)> {
        self.0.iter().map(|(name, value)| (&name.0, value))
    }

    fn write(&self, text: &mut Vec<u8>) {
        self.iter().for_each(|(name, value)| {
            text.extend([name.as_ref(), b": ", value, b"\r\n"].concat());
        });
        text.extend(b"\r\n");
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verb {
    Get,
    Head,
    Delete,
    Trace,
    Put,
    Post,
    Connect,
}

impl Verb {
    const ALL: [Self; 7] = [
        Self::Get,
        Self::Head,
        Self::Delete,
        Self::Trace,
        Self::Put,
        Self::Post,
        Self::Connect,
    ];

    pub fn parse(text: &[u8]) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|verb| verb.name().as_bytes() == text)
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Head => "HEAD",
            Self::Delete => "DELETE",
            Self::Trace => "TRACE",
            Self::Put => "PUT",
            Self::Post => "POST",
            Self::Connect => "CONNECT",
        }
    }

    pub fn expectation(self) -> Expectation {
        match self {
            Self::Head | Self::Delete | Self::Connect => Expectation::Headers,
            Self::Get | Self::Trace | Self::Put | Self::Post => Expectation::Content,
        }
    }
}

impl fmt::Display for Verb {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.name())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Expectation {
    Headers,
    Content,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub verb: Verb,
    pub resource: Bytes,
    pub headers: Headers,
    pub content: Bytes,
}

impl Request {
    pub fn header(&self) -> Bytes {
        let mut text = [
            self.verb.name().as_bytes(),
            b" ",
            &self.resource,
            b" HTTP/1.1\r\n",
        ]
        .concat();
        self.headers.write(&mut text);
        text.into()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Response {
    pub status: i32,
    pub headers: Headers,
    pub bytes: i64,
    pub content: Bytes,
}

impl Response {
    pub fn is_reusable(&self) -> bool {
        self.headers
            .get("Connection")
            .is_none_or(|told| told != "close")
    }
}

impl fmt::Display for Response {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(formatter, "Response Code: {}", self.status)?;
        writeln!(formatter, "Response ContentLen: {}", self.bytes)?;
        self.headers.iter().try_for_each(|(name, value)| {
            let (name, value) = (
                String::from_utf8_lossy(name),
                String::from_utf8_lossy(value),
            );
            writeln!(formatter, "Reponse Header: {name}: {value}")
        })?;
        let content = String::from_utf8_lossy(&self.content);
        write!(formatter, "-- RESPONSE CONTENT--\n{content}\n--------\n")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_names_ignore_case_and_keep_their_first_spelling() {
        let mut headers = Headers::default();
        headers.set("X-Amz-Date", "yesterday");
        headers.set("x-amz-date", "today");
        headers.append("accept", "text");
        headers.append("Accept", "xml");
        let request = Request {
            verb: Verb::Put,
            resource: "/kv".into(),
            headers,
            content: Bytes::new(),
        };
        let expected = "PUT /kv HTTP/1.1\r\naccept: text,xml\r\nX-Amz-Date: today\r\n\r\n";
        assert_eq!(request.header(), expected);
    }
}
