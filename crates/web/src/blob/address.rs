use std::collections::BTreeMap;

use bytes::Bytes;

use crate::{
    blob::knobs::{BlobKnobs, Knob},
    destination::{Destination, is_reachable},
    message::Headers,
};

const SCHEME: &str = "blobstore";
const STORES: [&str; 4] = ["s3.", "cos.", "oss-", "obs."];
pub const FORMAT: &str = "blobstore://<api_key>:<secret>:<security_token>@<host>[:<port>]/\
                          [?<param>=<value>[&<param>=<value>]...]";

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Credentials {
    pub key: String,
    pub secret: String,
    pub token: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Signature {
    Second,
    Fourth,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Address {
    pub destination: Destination,
    pub region: String,
    pub proxy: Option<Destination>,
    pub credentials: Option<Credentials>,
    pub knobs: BlobKnobs,
    pub headers: Headers,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Located {
    pub address: Address,
    pub resource: String,
    pub parameters: BTreeMap<String, String>,
}

#[derive(Clone, Copy)]
pub struct Reading<'a> {
    pub proxy: Option<&'a str>,
    pub defaults: BlobKnobs,
    pub signature: Signature,
}

struct Rest<'a>(&'a str);

impl<'a> Rest<'a> {
    fn until(&mut self, mark: &str) -> &'a str {
        let (taken, rest) = self.0.split_once(mark).unwrap_or((self.0, ""));
        self.0 = rest;
        taken
    }
}

pub fn guess_region(host: &str) -> String {
    let host = host.to_ascii_lowercase();
    let found = STORES.iter().find_map(|store| {
        let place = host.find(store)?;
        let is_whole = place == 0 || host.as_bytes()[place - 1] == b'.';
        is_whole.then(|| match *store {
            "oss-" => &host[place..],
            store => &host[place + store.len()..],
        })
    });
    found
        .map(|rest| rest.split('.').next().unwrap_or(rest).to_owned())
        .unwrap_or_default()
}

fn parse_proxy(text: &str) -> Result<Destination, String> {
    let body = match text.split_once("://") {
        None => text,
        Some(("http", body)) => body,
        Some((scheme, _)) => Err(format!(
            "Invalid proxy URL prefix '{scheme}'. Either don't use a prefix, or use http://"
        ))?,
    };
    let (host, service) = body.split_once(':').unwrap_or((body, ""));
    is_reachable(body)
        .then(|| Destination {
            host: host.into(),
            service: service.into(),
        })
        .ok_or_else(|| {
            format!(
                "'{body}' is not a valid value for proxy. Format should be either IP:port or \
                 host:port."
            )
        })
}

fn parse_credentials(text: &str) -> Credentials {
    let mut rest = Rest(text);
    Credentials {
        key: rest.until(":").into(),
        secret: rest.until(":").into(),
        token: rest.0.into(),
    }
}

fn parse_number(name: &str, value: &str) -> Result<i32, String> {
    value
        .parse::<i64>()
        .ok()
        .filter(|number| *number != 0 || value == "0")
        .map(|number| number as i32)
        .ok_or_else(|| format!("{value} is not a valid value for {name}"))
}

#[derive(Default)]
struct Parameters {
    region: Option<String>,
    headers: Headers,
    others: BTreeMap<String, String>,
}

impl Parameters {
    fn take(&mut self, knobs: BlobKnobs, name: &str, value: &str) -> Result<BlobKnobs, String> {
        match (name, Knob::named(name)) {
            ("header", _) => {
                let (field, text) = value
                    .split_once(':')
                    .filter(|(field, text)| !field.is_empty() && !text.is_empty())
                    .ok_or_else(|| {
                        format!(
                            "'{value}' is not a valid value for '{name}' parameter.  Format is \
                             <FieldName>:<FieldValue> where strings are not empty."
                        )
                    })?;
                let [field, text] =
                    [field, text].map(|part| Bytes::copy_from_slice(part.as_bytes()));
                self.headers.append(field, text);
                Ok(knobs)
            }
            ("region", _) => {
                self.region = Some(value.into());
                Ok(knobs)
            }
            (_, Some(knob)) => Ok(knobs.with(knob, parse_number(name, value)?)),
            (_, None) => {
                self.others.insert(name.into(), value.into());
                Ok(knobs)
            }
        }
    }
}

impl Address {
    pub fn parse(url: &str, reading: Reading<'_>) -> Result<Located, String> {
        let mut rest = Rest(url);
        let scheme = rest.until("://");
        (scheme == SCHEME)
            .then_some(())
            .ok_or_else(|| format!("Invalid blobstore URL prefix '{scheme}'"))?;
        let proxy = reading.proxy.map(parse_proxy).transpose()?;
        let credentials = url
            .contains('@')
            .then(|| parse_credentials(rest.until("@")));
        let place = rest.0.find(['/', '?']).unwrap_or(rest.0.len());
        let (authority, tail) = rest.0.split_at(place);
        let (resource, query) = match tail.strip_prefix('/') {
            Some(path) => path.split_once('?').unwrap_or((path, "")),
            None => ("", tail.strip_prefix('?').unwrap_or("")),
        };
        let (host, service) = authority.split_once(':').unwrap_or((authority, ""));
        (!host.is_empty())
            .then_some(())
            .ok_or("host cannot be empty")?;
        let mut parameters = Parameters::default();
        let mut knobs = reading.defaults;
        let mut query = Rest(query);
        let mut name = query.until("=");
        while !name.is_empty() {
            knobs = parameters.take(knobs, name, query.until("&"))?;
            name = query.until("=");
        }
        let region = parameters.region.unwrap_or_else(|| guess_region(host));
        let needs_region = region.is_empty() && reading.signature == Signature::Fourth;
        (!needs_region).then_some(()).ok_or(
            "Failed to get region from host or parameter in url, region is required for aws v4 \
             signature",
        )?;
        Ok(Located {
            address: Self {
                destination: Destination {
                    host: host.into(),
                    service: service.into(),
                },
                region,
                proxy,
                credentials,
                knobs,
                headers: parameters.headers,
            },
            resource: resource.into(),
            parameters: parameters.others,
        })
    }

    fn told_credentials(&self) -> String {
        self.credentials.as_ref().map_or(String::new(), |known| {
            let secret = match (known.secret.as_str(), known.token.as_str()) {
                ("", _) => String::new(),
                (secret, "") => format!(":{secret}:{secret}"),
                (secret, token) => format!(":{secret}:{secret}:{token}"),
            };
            format!("{}{secret}@", known.key)
        })
    }

    pub fn url_of(&self, resource: &str, parameters: &str, defaults: &BlobKnobs) -> String {
        let Destination { host, service } = &self.destination;
        let port = match service.as_str() {
            "" => String::new(),
            service => format!(":{service}"),
        };
        let headers = self.headers.iter().map(|(name, value)| {
            let (name, value) = (
                String::from_utf8_lossy(name),
                String::from_utf8_lossy(value),
            );
            format!("header={name}:{value}")
        });
        let told: Vec<String> = [parameters.to_owned()]
            .into_iter()
            .filter(|parameters| !parameters.is_empty())
            .chain(self.knobs.deviations(defaults))
            .chain(headers)
            .collect();
        let query = match told.is_empty() {
            true => String::new(),
            false => format!("?{}", told.join("&")),
        };
        let credentials = self.told_credentials();
        format!("{SCHEME}://{credentials}{host}{port}/{resource}{query}")
    }
}
