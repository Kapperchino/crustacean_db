use std::collections::BTreeMap;

use crustacean_encryption::json::{Json, Spelling};
use crustacean_runtime::event::{Event, Repetition, Severity};

use crate::{
    der::{Number, Tag},
    transcript::Dialect,
};

const CURVED: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01];
const PRIME_CURVE: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07];
const FACTORED: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01];
const COORDINATE: usize = 32;
const UNCOMPRESSED: u8 = 0x04;
const WHOLE_BYTES: u8 = 0;
const SECRETS: usize = 6;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Visibility {
    Public,
    Secret,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Key {
    pub visibility: Visibility,
    pub encoded: Vec<u8>,
}

pub trait Registrar {
    fn report(&self, event: Event);
    fn check(&self, key: &Key) -> Result<(), String>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refused;

struct Point {
    x: Number,
    y: Number,
}

impl Point {
    fn encoded(&self) -> Option<Vec<u8>> {
        let [x, y] = [self.x.padded(COORDINATE)?, self.y.padded(COORDINATE)?];
        Some([&[WHOLE_BYTES, UNCOMPRESSED][..], &x, &y].concat())
    }

    fn public(&self) -> Option<Vec<u8>> {
        let kind = Tag::Sequence.joining([Tag::Name.around(CURVED), Tag::Name.around(PRIME_CURVE)]);
        Some(Tag::Sequence.joining([kind, Tag::Bits.around(&self.encoded()?)]))
    }

    fn secret(&self, secret: &Number) -> Option<Vec<u8>> {
        Some(Tag::Sequence.joining([
            Number::from(&[1][..]).encoded(),
            Tag::Octets.around(&secret.padded(COORDINATE)?),
            Tag::Curve.joining([Tag::Name.around(PRIME_CURVE)]),
            Tag::Point.joining([Tag::Bits.around(&self.encoded()?)]),
        ]))
    }
}

struct Product {
    modulus: Number,
    exponent: Number,
}

impl Product {
    fn public(&self) -> Vec<u8> {
        let kind = Tag::Sequence.joining([Tag::Name.around(FACTORED), Tag::Nothing.around(&[])]);
        let numbers = Tag::Sequence.joining([self.modulus.encoded(), self.exponent.encoded()]);
        let numbers = [&[WHOLE_BYTES][..], &numbers].concat();
        Tag::Sequence.joining([kind, Tag::Bits.around(&numbers)])
    }

    fn secret(&self, secrets: &[Number]) -> Vec<u8> {
        Tag::Sequence.joining([
            Number::from(&[][..]).encoded(),
            self.modulus.encoded(),
            self.exponent.encoded(),
            secrets.iter().flat_map(Number::encoded).collect(),
        ])
    }
}

fn unfit(issue: &'static str) -> Event {
    Event::new(Severity::Alarm, c"JsonWebKeySetParseError")
        .repeated(Repetition::OncePerTenSeconds)
        .detail(c"Issue", issue)
}

struct Entry<'a, R> {
    registrar: &'a R,
    index: usize,
    members: &'a Json,
}

impl<'a, R: Registrar> Entry<'a, R> {
    fn flawed(&self, issue: &'static str) -> Event {
        Event::new(Severity::Alarm, c"JsonWebKeyParseError")
            .repeated(Repetition::OncePerTenSeconds)
            .detail(c"Issue", issue)
            .detail(c"KeyIndexBase0", self.index)
    }

    fn refuse(&self, event: Event) -> Refused {
        self.registrar.report(event);
        Refused
    }

    fn optional(&self, name: &'static str) -> Result<Option<&'a [u8]>, Refused> {
        self.members
            .member(name)
            .map(|member| {
                member.as_text().ok_or_else(|| {
                    let event = self.flawed("Expected member is not a string");
                    self.refuse(event.detail(c"MemberName", name))
                })
            })
            .transpose()
    }

    fn required(&self, name: &'static str) -> Result<&'a [u8], Refused> {
        self.optional(name)?.ok_or_else(|| {
            let event = self.flawed("Missing required member");
            self.refuse(event.detail(c"Member", name))
        })
    }

    fn insist(
        &self,
        name: &'static str,
        wanted: &str,
        flaw: impl Fn(&[u8]) -> Event,
    ) -> Result<(), Refused> {
        let found = self.required(name)?;
        match found == wanted.as_bytes() {
            true => Ok(()),
            false => Err(self.refuse(flaw(found))),
        }
    }

    fn number(
        &self,
        family: &'static str,
        name: &'static str,
        code: &[u8],
    ) -> Result<Number, Refused> {
        let digits = Dialect::Link.decode(code).ok_or_else(|| {
            self.refuse(
                self.flawed("Base64URL decoding for parameter failed")
                    .detail(c"Algorithm", family)
                    .detail(c"Parameter", name),
            )
        })?;
        Ok(Number::from(digits.as_slice()))
    }

    fn checked(
        &self,
        visibility: Visibility,
        encoded: Option<Vec<u8>>,
        step: &'static str,
    ) -> Result<Key, Refused> {
        let refuse = |explanation| {
            let event = self.flawed(step).detail(c"OpenSSLError", explanation);
            self.refuse(event)
        };
        let encoded = encoded.ok_or_else(|| refuse(String::new()))?;
        let key = Key {
            visibility,
            encoded,
        };
        self.registrar.check(&key).map_err(refuse)?;
        Ok(key)
    }

    fn curved(&self) -> Result<Key, Refused> {
        self.insist("alg", "ES256", |found| {
            self.flawed("Unsupported EC algorithm")
                .detail(c"Algorithm", found)
        })?;
        self.insist("crv", "P-256", |found| {
            self.flawed("Unsupported EC curve").detail(c"Curve", found)
        })?;
        let [x, y] = [self.required("x")?, self.required("y")?];
        let secret = self.optional("d")?;
        let point = Point {
            x: self.number("EC", "x", x)?,
            y: self.number("EC", "y", y)?,
        };
        let secret = secret
            .map(|secret| self.number("EC", "d", secret))
            .transpose()?;
        let (visibility, encoded) = match secret {
            Some(secret) => (Visibility::Secret, point.secret(&secret)),
            None => (Visibility::Public, point.public()),
        };
        self.checked(visibility, encoded, "EC_POINT_set_affine_coordinates()")
    }

    fn factored(&self) -> Result<Key, Refused> {
        self.insist("alg", "RS256", |found| {
            self.flawed("Unsupported RSA algorithm")
                .detail(c"Algorithm", found)
        })?;
        let [modulus, exponent] = [self.required("n")?, self.required("e")?];
        let secrets = ["d", "p", "q", "dp", "dq", "qi"]
            .into_iter()
            .map(|name| Ok((name, self.optional(name)?)))
            .collect::<Result<Vec<_>, Refused>>()?;
        let present = secrets.iter().filter(|(_, code)| code.is_some()).count();
        match present {
            0 | SECRETS => Ok(()),
            _ => {
                let event = self.flawed("Private key arguments partially exist");
                Err(self.refuse(event.detail(c"NumMissingArgs", SECRETS - present)))
            }
        }?;
        let product = Product {
            modulus: self.number("RSA", "n", modulus)?,
            exponent: self.number("RSA", "e", exponent)?,
        };
        let secrets = secrets
            .into_iter()
            .filter_map(|(name, code)| Some(self.number("RSA", name, code?)))
            .collect::<Result<Vec<_>, Refused>>()?;
        let (visibility, encoded) = match secrets.is_empty() {
            true => (Visibility::Public, product.public()),
            false => (Visibility::Secret, product.secret(&secrets)),
        };
        self.checked(visibility, Some(encoded), "EVP_PKEY_fromdata() for EC")
    }

    fn key(&self, kind: &[u8]) -> Result<Key, Refused> {
        match kind {
            b"EC" => self.curved(),
            b"RSA" => self.factored(),
            _ => {
                let event = self.flawed("Unsupported key type");
                Err(self.refuse(event.detail(c"KeyType", kind)))
            }
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeySet(BTreeMap<Vec<u8>, Key>);

impl KeySet {
    pub fn iter(&self) -> impl Iterator<Item = (&Vec<u8>, &Key)> {
        self.0.iter()
    }

    pub fn read(text: &[u8], uses: &[&[u8]], registrar: &impl Registrar) -> Result<Self, Refused> {
        let refuse = |event| {
            registrar.report(event);
            Refused
        };
        let document = Json::read(text, Spelling::Characters).map_err(|malformed| {
            refuse(
                unfit("ParseError")
                    .detail(c"Message", malformed.flaw.explanation())
                    .detail(c"Offset", malformed.offset),
            )
        })?;
        let keys = document
            .member("keys")
            .and_then(Json::as_array)
            .ok_or_else(|| {
                let issue = "JWKS must be an object and have 'keys' array member";
                refuse(unfit(issue))
            })?;
        keys.iter()
            .enumerate()
            .try_fold(Self::default(), |mut set, (index, members)| {
                let entry = Entry {
                    registrar,
                    index,
                    members,
                };
                match members {
                    Json::Object(_) => Ok(()),
                    _ => Err(refuse(unfit("element of 'keys' array must be an object"))),
                }?;
                let [kind, name] = [entry.required("kty")?, entry.required("kid")?];
                match entry.optional("use")? {
                    Some(found) if !uses.is_empty() && !uses.contains(&found) => {
                        let event = entry.flawed("Illegal optional 'use' member found");
                        Err(entry.refuse(event.detail(c"Use", found)))
                    }
                    Some(_) | None => Ok(()),
                }?;
                let key = entry.key(kind)?;
                match set.0.insert(name.to_vec(), key) {
                    None => Ok(set),
                    Some(_) => {
                        let event = entry.flawed("Duplicate key name");
                        Err(entry.refuse(event.detail(c"KeyName", name)))
                    }
                }
            })
    }
}
