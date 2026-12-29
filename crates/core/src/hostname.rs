use std::{
    fmt::{self, Display, Formatter},
    str::FromStr,
};

use crate::address::Unreadable;

const SEAL: &str = ":tls";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Protection {
    Plain,
    Sealed,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Hostname {
    pub host: String,
    pub service: String,
    pub protection: Protection,
}

fn is_number(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|digit| digit.is_ascii_digit())
}

fn is_name(host: &str) -> bool {
    let is_letter = |letter: u8| letter.is_ascii_alphanumeric() || b"_-.".contains(&letter);
    let digits = host.bytes().filter(u8::is_ascii_digit).count();
    let dots = host.bytes().filter(|letter| *letter == b'.').count();
    let is_numeric = digits >= 4 && digits + dots == host.len();
    let is_dotted_well = !host.starts_with('.') && !host.contains("..");
    !host.is_empty() && host.bytes().all(is_letter) && is_dotted_well && !is_numeric
}

impl FromStr for Hostname {
    type Err = Unreadable;

    fn from_str(text: &str) -> Result<Self, Unreadable> {
        let (text, protection) = match text.strip_suffix(SEAL) {
            Some(text) => (text, Protection::Sealed),
            None => (text, Protection::Plain),
        };
        text.split_once(':')
            .filter(|(host, service)| is_name(host) && is_number(service))
            .map(|(host, service)| Self {
                host: host.to_owned(),
                service: service.to_owned(),
                protection,
            })
            .ok_or(Unreadable)
    }
}

impl Display for Hostname {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        let seal = match self.protection {
            Protection::Plain => "",
            Protection::Sealed => SEAL,
        };
        write!(formatter, "{}:{}{seal}", self.host, self.service)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_told_from_addresses() {
        let names = [
            "localhost:1234",
            "host-name:1234",
            "host.name:1234",
            "host-name_part1.host-name_part2:1234:tls",
            "123:80",
            "trailing.:80",
        ];
        names.iter().for_each(|name| {
            let read: Hostname = name.parse().unwrap();
            assert_eq!(read.to_string(), *name);
        });
        let others = [
            "127.0.0.1:1234",
            "127.0.0.1:1234:tls",
            "[2001:0db8:85a3:0000:0000:8a2e:0370:7334]:4800",
            "[::1]:4800:tls",
            "2001:0db8:85a3:0000:0000:8a2e:0370:7334",
            "1234",
            "1234:80",
            ".host:80",
            "two..dots:80",
            "host:",
            "host:tls",
            ":80",
        ];
        others.iter().for_each(|other| {
            assert_eq!(other.parse::<Hostname>(), Err(Unreadable), "{other}");
        });
    }
}
