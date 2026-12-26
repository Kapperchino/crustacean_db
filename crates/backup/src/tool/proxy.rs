use std::net::Ipv6Addr;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Proxy(String);

impl Proxy {
    pub fn parse(text: &str) -> Option<Self> {
        let is_known = is_hostname(text) || is_address(text);
        is_known.then(|| Self(text.into()))
    }

    pub fn text(&self) -> &str {
        &self.0
    }
}

fn is_number(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|digit| digit.is_ascii_digit())
}

fn is_hostname(text: &str) -> bool {
    let text = text.strip_suffix(":tls").unwrap_or(text);
    text.split_once(':').is_some_and(|(host, port)| {
        let is_letter = |letter: u8| letter.is_ascii_alphanumeric() || b"_-.".contains(&letter);
        let is_name = host.bytes().all(is_letter) && !host.starts_with('.') && !host.contains("..");
        let digits = host.bytes().filter(u8::is_ascii_digit).count();
        let dots = host.bytes().filter(|letter| *letter == b'.').count();
        let is_numeric = digits >= 4 && digits + dots == host.len();
        !host.is_empty() && is_name && !is_numeric && is_number(port)
    })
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
