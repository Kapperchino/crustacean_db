use std::borrow::Cow;

use crustacean_encryption::json::{Json, Spelling};

use crate::{
    der::{Number, Tag},
    transcript::Dialect,
};

const TENANT_BYTES: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Algorithm {
    Factored,
    Curved,
}

impl Algorithm {
    fn named(name: &[u8]) -> Option<Self> {
        match name {
            b"RS256" => Some(Self::Factored),
            b"ES256" => Some(Self::Curved),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Factored => "RS256",
            Self::Curved => "ES256",
        }
    }
}

pub struct Tenant(pub i64);

impl std::fmt::Display for Tenant {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let sign = match self.0 {
            ..0 => "-",
            0.. => "",
        };
        write!(formatter, "{sign}{:#x}", self.0.unsigned_abs())
    }
}

pub fn listed(tenants: &[i64], separator: &str) -> String {
    let tenants: Vec<String> = tenants
        .iter()
        .map(|tenant| Tenant(*tenant).to_string())
        .collect();
    tenants.join(separator)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Token {
    pub algorithm: Algorithm,
    pub key: Vec<u8>,
    pub issuer: Option<Vec<u8>>,
    pub subject: Option<Vec<u8>>,
    pub audience: Option<Vec<Vec<u8>>>,
    pub issued: Option<u64>,
    pub expires: Option<u64>,
    pub starts: Option<u64>,
    pub id: Option<Vec<u8>>,
    pub tenants: Option<Vec<i64>>,
    pub signature: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Signed<'a> {
    pub token: Token,
    pub input: &'a [u8],
}

type Flaw = Cow<'static, str>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unreadable<'a> {
    pub flaw: Flaw,
    pub input: Option<&'a [u8]>,
}

struct Header {
    algorithm: Algorithm,
    key: Vec<u8>,
}

impl Header {
    fn read(code: &[u8]) -> Result<Self, Flaw> {
        let header = Dialect::Link
            .decode(code)
            .ok_or("Failed to decode base64 header")?;
        let header = Json::read(&header, Spelling::Characters)
            .map_err(|_| "Failed to parse header as JSON")?;
        let header = Some(header)
            .filter(|header| matches!(header, Json::Object(_)))
            .ok_or("Header is not a JSON object")?;
        let text = |name| header.member(name).and_then(Json::as_text);
        let kind = text("typ").ok_or("No 'typ' field")?;
        let algorithm = text("alg").ok_or("No 'alg' field")?;
        let key = text("kid").ok_or("No 'kid' field")?;
        match kind {
            b"JWT" => Ok(()),
            _ => Err("'typ' is not 'JWT'"),
        }?;
        Ok(Self {
            algorithm: Algorithm::named(algorithm).ok_or("Unsupported algorithm")?,
            key: key.to_vec(),
        })
    }
}

struct Payload(Json);

impl Payload {
    fn read(code: &[u8]) -> Result<Self, Flaw> {
        let payload = Dialect::Link
            .decode(code)
            .ok_or("Failed to base64-decode payload part")?;
        let payload = Json::read(&payload, Spelling::Characters)
            .map_err(|_| "Token payload part is not valid JSON")?;
        Ok(Some(payload)
            .filter(|payload| matches!(payload, Json::Object(_)))
            .map(Self)
            .ok_or("Token payload is not a JSON object")?)
    }

    fn field<T>(
        &self,
        name: &str,
        read: impl Fn(&Json) -> Result<T, Flaw>,
    ) -> Result<Option<T>, Flaw> {
        self.0.member(name).map(read).transpose()
    }

    fn text(&self, name: &str) -> Result<Option<Vec<u8>>, Flaw> {
        self.field(name, |field| {
            let text = field.as_text().map(<[u8]>::to_vec);
            text.ok_or_else(|| format!("'{name}' is not a string").into())
        })
    }

    fn seconds(&self, name: &str) -> Result<Option<u64>, Flaw> {
        self.field(name, |field| {
            let number = match field {
                Json::Integer(number) => Ok(*number as f64),
                Json::Real(number) => Ok(*number),
                _ => Err(format!("'{name}' is not a number")),
            }?;
            match number < 0.0 {
                true => Err(format!("negative '{name}' value is not allowed").into()),
                false => Ok(number as u64),
            }
        })
    }

    fn audience(&self) -> Result<Option<Vec<Vec<u8>>>, Flaw> {
        self.field("aud", |field| match field {
            Json::Text(audience) => Ok(vec![audience.clone()]),
            Json::Array(audiences) => elements("aud", audiences)
                .map(|audience| audience.map(|(_, audience)| audience.to_vec()))
                .collect(),
            _ => Err("'aud' is not an array or a string".into()),
        })
    }

    fn tenants(&self) -> Result<Option<Vec<i64>>, Flaw> {
        self.field("tenants", |field| {
            let tenants = field.as_array().ok_or("'tenants' is not an array")?;
            elements("tenants", tenants)
                .map(|tenant| tenant.and_then(|(place, code)| tenant_of(place, code)))
                .collect()
        })
    }
}

fn elements<'a>(
    name: &str,
    items: &'a [Json],
) -> impl Iterator<Item = Result<(usize, &'a [u8]), Flaw>> {
    items.iter().zip(1..).map(move |(item, place)| {
        let text = item.as_text().map(|text| (place, text));
        text.ok_or_else(|| format!("{place}th element of '{name}' is not a string").into())
    })
}

fn tenant_of(place: usize, code: &[u8]) -> Result<i64, Flaw> {
    let prefix = Dialect::Standard
        .decode(code)
        .ok_or_else(|| format!("Failed to base64-decode {place}th element of 'tenants'"))?;
    <[u8; TENANT_BYTES]>::try_from(prefix.as_slice())
        .map(i64::from_be_bytes)
        .map_err(|_| {
            let length = prefix.len();
            let flaw = format!(
                "{place}th element of 'tenants' has an invalid bytewise length of {length}"
            );
            flaw.into()
        })
}

impl Token {
    fn joined(header: &[u8], payload: &[u8], signature: &[u8]) -> Result<Self, Flaw> {
        let Header { algorithm, key } = Header::read(header)?;
        let payload = Payload::read(payload)?;
        Ok(Self {
            algorithm,
            key,
            issuer: payload.text("iss")?,
            subject: payload.text("sub")?,
            audience: payload.audience()?,
            id: payload.text("jti")?,
            issued: payload.seconds("iat")?,
            expires: payload.seconds("exp")?,
            starts: payload.seconds("nbf")?,
            tenants: payload.tenants()?,
            signature: Dialect::Link
                .decode(signature)
                .ok_or("Failed to base64url-decode signature part")?,
        })
    }

    pub fn read(text: &[u8]) -> Result<Signed<'_>, Unreadable<'_>> {
        let mut parts = text.splitn(3, |byte| *byte == b'.');
        let mut part = || parts.next().filter(|part| !part.is_empty());
        match (part(), part(), part()) {
            (Some(header), Some(payload), Some(signature)) => {
                let input = &text[..header.len() + 1 + payload.len()];
                Self::joined(header, payload, signature)
                    .map(|token| Signed { token, input })
                    .map_err(|flaw| Unreadable {
                        flaw,
                        input: Some(input),
                    })
            }
            _ => Err(Unreadable {
                flaw: "Token does not follow header.payload.signature structure".into(),
                input: None,
            }),
        }
    }

    pub fn encoded_signature(&self) -> Vec<u8> {
        match self.algorithm {
            Algorithm::Factored => self.signature.clone(),
            Algorithm::Curved => {
                let half = self.signature.len() / 2;
                let [first, second] = [0, half]
                    .map(|start| Number::from(&self.signature[start..start + half]).encoded());
                Tag::Sequence.joining([first, second])
            }
        }
    }

    pub fn described(&self) -> Vec<u8> {
        let number = |number: Option<u64>| number.map(|number| number.to_string().into_bytes());
        let bracketed = |items: &[u8]| [b"[", items, b"]"].concat();
        let audience = self
            .audience
            .as_ref()
            .map(|names| bracketed(&names.join(&b","[..])));
        let tenants = self
            .tenants
            .as_ref()
            .map(|tenants| bracketed(listed(tenants, ",").as_bytes()));
        [
            ("alg", Some(self.algorithm.name().as_bytes().to_vec())),
            ("kid", Some(self.key.clone())),
            ("iss", self.issuer.clone()),
            ("sub", self.subject.clone()),
            ("aud", audience),
            ("iat", number(self.issued)),
            ("exp", number(self.expires)),
            ("nbf", number(self.starts)),
            ("jti", self.id.clone()),
            ("tenants", tenants),
        ]
        .into_iter()
        .filter_map(|(name, value)| Some([name.as_bytes(), b"=", &value?].concat()))
        .collect::<Vec<_>>()
        .join(&b' ')
    }
}
