use hmac::{Hmac, KeyInit, Mac};
use sha1::Sha1;
use sha2::{Digest, Sha256};

use crate::{
    blob::address::{Credentials, Signature},
    encoding::{Dialect, base64},
    message::{Headers, Verb},
    utc::Utc,
};

const ALGORITHM: &str = "AWS4-HMAC-SHA256";
const UNSIGNED: &str = "UNSIGNED-PAYLOAD";

pub struct Signing<'a> {
    pub credentials: &'a Credentials,
    pub region: &'a str,
    pub verb: Verb,
    pub resource: &'a str,
    pub moment: Utc,
}

pub struct Canonical {
    pub path: String,
    pub parameters: Vec<String>,
}

impl Canonical {
    pub fn of(resource: &str, signature: Signature) -> Self {
        let (path, query) = resource.rsplit_once('?').unwrap_or((resource, ""));
        let path = path.split_once('/').map_or("", |(_, path)| path);
        let (paths, parameters) = match signature {
            Signature::Second => (Dialect::Plain, Dialect::Plain),
            Signature::Fourth => (Dialect::Path, Dialect::Parameter),
        };
        Self {
            path: paths.encode(&format!("/{path}")),
            parameters: query
                .split('&')
                .take_while(|parameter| !parameter.is_empty())
                .map(|parameter| {
                    let (name, value) = parameter.split_once('=').unwrap_or((parameter, ""));
                    format!("{}={}", parameters.encode(name), parameters.encode(value))
                })
                .collect(),
        }
    }

    pub fn target(self) -> String {
        match self.parameters.is_empty() {
            true => self.path,
            false => format!("{}?{}", self.path, self.parameters.join("&")),
        }
    }
}

fn hex(bytes: impl AsRef<[u8]>) -> String {
    bytes
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn keyed(key: &[u8], message: &str) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("any length is a key");
    mac.update(message.as_bytes());
    mac.finalize().into_bytes().to_vec()
}

fn text(value: Option<&bytes::Bytes>) -> String {
    value.map_or(String::new(), |value| {
        String::from_utf8_lossy(value).into_owned()
    })
}

impl Signing<'_> {
    pub fn sign(&self, signature: Signature, headers: &mut Headers) {
        match signature {
            Signature::Second => self.sign_second(headers),
            Signature::Fourth => self.sign_fourth(headers),
        }
    }

    fn sign_fourth(&self, headers: &mut Headers) {
        let Credentials { key, secret, .. } = self.credentials;
        let (stamp, day) = (self.moment.stamp(), self.moment.day_stamp());
        headers.set("x-amz-content-sha256", UNSIGNED);
        headers.set("x-amz-date", stamp.clone());
        let named = ["Host", "Content-Type", "Content-MD5"]
            .into_iter()
            .filter_map(|name| Some((name.to_lowercase(), text(Some(headers.get(name)?)))));
        let extensions = headers
            .iter()
            .filter(|(name, _)| name.starts_with(b"x-amz"))
            .map(|(name, value)| (text(Some(name)).to_lowercase(), text(Some(value))));
        let mut signed: Vec<(String, String)> = named
            .chain(extensions)
            .map(|(name, value)| (name, value.trim().to_owned()))
            .collect();
        signed.sort();
        let lines: String = signed
            .iter()
            .map(|(name, value)| format!("{name}:{value}\n"))
            .collect();
        let names: Vec<&str> = signed.iter().map(|(name, _)| name.as_str()).collect();
        let names = names.join(";");
        let mut canonical = Canonical::of(self.resource, Signature::Fourth);
        canonical.parameters.sort();
        let request = format!(
            "{}\n{}\n{}\n{lines}\n{names}\n{UNSIGNED}",
            self.verb,
            canonical.path,
            canonical.parameters.join("&"),
        );
        let scope = format!("{day}/{}/s3/aws4_request", self.region);
        let digest = hex(Sha256::digest(request));
        let message = format!("{ALGORITHM}\n{stamp}\n{scope}\n{digest}");
        let key_of_day = keyed(format!("AWS4{secret}").as_bytes(), &day);
        let signer = [self.region, "s3", "aws4_request"]
            .into_iter()
            .fold(key_of_day, |key, part| keyed(&key, part));
        let signature = hex(keyed(&signer, &message));
        headers.set(
            "Authorization",
            format!(
                "{ALGORITHM} Credential={key}/{scope}, SignedHeaders={names}, \
                 Signature={signature}"
            ),
        );
    }

    fn sign_second(&self, headers: &mut Headers) {
        let Credentials { key, secret, .. } = self.credentials;
        let date = self.moment.dated();
        headers.set("Date", date.clone());
        let extensions: String = headers
            .iter()
            .filter(|(name, _)| name.starts_with(b"x-amz") || name.starts_with(b"x-icloud"))
            .map(|(name, value)| format!("{}:{}\n", text(Some(name)), text(Some(value))))
            .collect();
        let resource = match self.verb {
            Verb::Get => self
                .resource
                .rsplit_once('?')
                .map_or(self.resource, |(path, _)| path),
            _ => self.resource,
        };
        let message = format!(
            "{}\n{}\n{}\n{date}\n{extensions}{resource}",
            self.verb,
            text(headers.get("Content-MD5")),
            text(headers.get("Content-Type")),
        );
        let mut mac = Hmac::<Sha1>::new_from_slice(secret.as_bytes()).expect("any length is a key");
        mac.update(message.as_bytes());
        let signature = base64(mac.finalize().into_bytes());
        headers.set("Authorization", format!("AWS {key}:{signature}"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn authorization(
        verb: Verb,
        region: &str,
        resource: &str,
        signature: Signature,
        given: &[(&'static str, &'static str)],
    ) -> String {
        let credentials = Credentials {
            key: "AKIAIOSFODNN7EXAMPLE".into(),
            secret: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            token: String::new(),
        };
        let mut headers = Headers::default();
        given
            .iter()
            .for_each(|(name, value)| headers.set(*name, *value));
        let signing = Signing {
            credentials: &credentials,
            region,
            verb,
            resource,
            moment: Utc::at(1_369_353_600),
        };
        signing.sign(signature, &mut headers);
        text(headers.get("Authorization"))
    }

    #[test]
    fn the_fourth_signature_matches_upstreams_vectors() {
        let host = [("Host", "s3.amazonaws.com")];
        let told = authorization(
            Verb::Get,
            "amazonaws",
            "/test.txt",
            Signature::Fourth,
            &host,
        );
        assert_eq!(
            told,
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/amazonaws/s3/aws4_request, \
             SignedHeaders=host;x-amz-content-sha256;x-amz-date, \
             Signature=c6037f4b174f2019d02d7085a611cef8adfe1efe583e220954dc85d59cd31ba3"
        );
        let resource = "/test/examplebucket?Action=DescribeRegions&Version=2013-10-15";
        let told = authorization(Verb::Get, "amazonaws", resource, Signature::Fourth, &host);
        assert!(told.ends_with("426f04e71e191fbc30096c306fe1b11ce8f026a7be374541862bbee320cce71c"));
        let headers = [
            ("Host", "s3.us-west-2.amazonaws.com"),
            ("Content-Type", "Application/x-amz-json-1.0"),
        ];
        let told = authorization(
            Verb::Post,
            "us-west-2",
            "/simple.json",
            Signature::Fourth,
            &headers,
        );
        assert!(told.contains("SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date,"));
        assert!(told.ends_with("cf095e36bed9cd3139c2e8b3e20c296a79d8540987711bf3a0d816b19ae00314"));
    }

    #[test]
    fn the_query_of_a_listing_is_not_in_the_second_signature() {
        let signed = |resource| authorization(Verb::Get, "", resource, Signature::Second, &[]);
        assert_eq!(signed("/bucket/?marker=a"), signed("/bucket/"));
        assert!(signed("/bucket/").starts_with("AWS AKIAIOSFODNN7EXAMPLE:"));
    }

    #[test]
    fn a_target_is_escaped_part_by_part() {
        let target = |signature| Canonical::of("/a b/c~d?uploads&x=1/2", signature).target();
        assert_eq!(target(Signature::Fourth), "/a%20b/c~d?uploads=&x=1%2F2");
        assert_eq!(target(Signature::Second), "/a%20b/c%7Ed?uploads=&x=1/2");
    }
}
