use crate::destination::{Destination, Security};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Openness {
    Refused,
    Allowed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Trouble {
    UnknownProtocol(String),
    OpenProtocol(String),
    Malformed(&'static str),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestUrl {
    pub security: Security,
    pub destination: Destination,
    pub resource: String,
    pub parameters: String,
}

impl RestUrl {
    pub fn parse(text: &str, openness: Openness) -> Result<Self, Trouble> {
        let (protocol, rest) = text.split_once("://").unwrap_or((text, ""));
        let protocol = protocol.to_ascii_lowercase();
        let security = match (protocol.as_str(), openness) {
            ("https", _) => Ok(Security::Encrypted),
            ("http", Openness::Allowed) => Ok(Security::Open),
            ("http", Openness::Refused) => Err(Trouble::OpenProtocol(protocol)),
            _ => Err(Trouble::UnknownProtocol(protocol)),
        }?;
        let place = rest.find(['/', '?']).unwrap_or(rest.len());
        let (authority, tail) = rest.split_at(place);
        let (path, parameters) = match tail.strip_prefix('/') {
            Some(path) => path.split_once('?').unwrap_or((path, "")),
            None => ("", ""),
        };
        let (host, service) = authority.split_once(':').unwrap_or((authority, ""));
        match host {
            "" => Err(Trouble::Malformed("host cannot be empty")),
            host => Ok(Self {
                security,
                destination: Destination {
                    host: host.into(),
                    service: service.into(),
                },
                resource: format!("/{path}"),
                parameters: parameters.into(),
            }),
        }
    }

    pub fn told(&self, body: &str) -> String {
        let Self {
            destination: Destination { host, service },
            resource,
            parameters,
            ..
        } = self;
        format!(
            "Host {host} Service {service} Resource {resource} ReqParams {parameters} Body {body}"
        )
    }

    pub fn connection_kind(&self) -> &'static str {
        match self.security {
            Security::Encrypted => "https:1",
            Security::Open => "http:0",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls_are_taken_apart() {
        let url = RestUrl::parse("HTTPS://host:80//foo/bar?a,b", Openness::Refused);
        let url = url.expect("it is well formed");
        assert_eq!(url.security, Security::Encrypted);
        assert_eq!(url.destination.to_string(), "host:80");
        assert_eq!(
            (url.resource.as_str(), url.parameters.as_str()),
            ("//foo/bar", "a,b")
        );
        let bare = RestUrl::parse("http://host", Openness::Allowed).expect("it has a host");
        assert_eq!(
            (bare.resource.as_str(), bare.destination.service.as_str()),
            ("/", "")
        );
    }

    #[test]
    fn other_protocols_and_missing_hosts_are_refused() {
        let trouble = |text| RestUrl::parse(text, Openness::Refused).expect_err("it is refused");
        assert_eq!(
            trouble("httpx://a/b"),
            Trouble::UnknownProtocol("httpx".into())
        );
        assert_eq!(trouble("http://a/b"), Trouble::OpenProtocol("http".into()));
        assert_eq!(
            trouble("https://:/b"),
            Trouble::Malformed("host cannot be empty")
        );
    }
}
