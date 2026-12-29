use std::{fmt, net::Ipv6Addr};

use crustacean_core::hostname::Hostname;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(i32)]
pub enum Security {
    Open,
    Encrypted,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Destination {
    pub host: String,
    pub service: String,
}

impl fmt::Display for Destination {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}:{}", self.host, self.service)
    }
}

pub fn is_reachable(text: &str) -> bool {
    text.parse::<Hostname>().is_ok() || is_address(text)
}

fn is_number(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|digit| digit.is_ascii_digit())
}

fn is_address(text: &str) -> bool {
    let text = text.split("(fromHostname)").next().unwrap_or(text);
    let text = text.strip_suffix(":tls").unwrap_or(text);
    text.rsplit_once(':').is_some_and(|(host, port)| {
        let bracketed = host.strip_prefix('[').and_then(|ip| ip.strip_suffix(']'));
        let is_ip = match bracketed {
            Some(ip) => ip.parse::<Ipv6Addr>().is_ok(),
            None => host.split('.').count() == 4 && host.split('.').all(is_number),
        };
        is_ip && is_number(port)
    })
}
