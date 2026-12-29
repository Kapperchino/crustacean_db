use std::{collections::BTreeMap, ops::RangeInclusive};

use rustls_pki_types::{CertificateDer, UnixTime};

use crate::der::{Element, Elements};

const ALTERNATIVE_NAME: &[u8] = &[0x55, 0x1D, 0x11];
const PURPOSES: &[u8] = &[0x55, 0x1D, 0x25];
const ANY_PURPOSE: &[u8] = &[0x55, 0x1D, 0x25, 0x00];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Party {
    Subject,
    Issuer,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Purpose {
    Server,
    Client,
}

impl Purpose {
    fn identifier(self) -> &'static [u8] {
        match self {
            Self::Server => &[0x2B, 6, 1, 5, 5, 7, 3, 1],
            Self::Client => &[0x2B, 6, 1, 5, 5, 7, 3, 2],
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NameKind {
    Email,
    Domain,
    Resource,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AlternativeName {
    pub kind: NameKind,
    pub text: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Certificate {
    der: CertificateDer<'static>,
    issuer: Vec<u8>,
    subject: Vec<u8>,
    lifetime: RangeInclusive<i64>,
    extensions: BTreeMap<Vec<u8>, Vec<u8>>,
}

fn seconds(time: Element) -> Option<i64> {
    const SHORT: u8 = 0x17;
    let text = std::str::from_utf8(time.body).ok()?;
    let number = |place: RangeInclusive<usize>| text.get(place)?.parse::<i64>().ok();
    let (year, rest) = match time.tag {
        SHORT => {
            let year = number(0..=1)?;
            (year + if year < 50 { 2000 } else { 1900 }, 2)
        }
        _ => (number(0..=3)?, 4),
    };
    let part = |index: usize| number(rest + 2 * index..=rest + 2 * index + 1);
    let (month, day) = (part(0)?, part(1)?);
    let (hour, minute, second) = (part(2)?, part(3)?, part(4)?);
    let year = year - i64::from(month <= 2);
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let days = era * 146_097 + day_of_era - 719_468;
    Some(((days * 24 + hour) * 60 + minute) * 60 + second)
}

impl Certificate {
    pub fn read(der: &CertificateDer) -> Option<Self> {
        const VERSION: u8 = 0xA0;
        const EXTENSIONS: u8 = 0xA3;
        const OCTETS: u8 = 0x04;
        let signed = Elements(der).next()?;
        let content = signed.parts().next()?;
        let mut fields = content.parts().skip_while(|field| field.tag == VERSION);
        let (_serial, _algorithm) = (fields.next()?, fields.next()?);
        let (issuer, validity, subject) = (fields.next()?, fields.next()?, fields.next()?);
        let mut limits = validity.parts();
        let (first, last) = (seconds(limits.next()?)?, seconds(limits.next()?)?);
        let extensions = fields
            .filter(|field| field.tag == EXTENSIONS)
            .flat_map(Element::parts)
            .flat_map(Element::parts)
            .filter_map(|extension| {
                let mut parts = extension.parts();
                let identifier = parts.next()?;
                let value = parts.find(|part| part.tag == OCTETS)?;
                Some((identifier.body.to_vec(), value.body.to_vec()))
            });
        Some(Self {
            der: der.clone().into_owned(),
            issuer: issuer.body.to_vec(),
            subject: subject.body.to_vec(),
            lifetime: first..=last,
            extensions: extensions.collect(),
        })
    }

    pub fn der(&self) -> &CertificateDer<'static> {
        &self.der
    }

    pub fn is_self_issued(&self) -> bool {
        self.issuer == self.subject
    }

    pub fn is_issued_by(&self, other: &Self) -> bool {
        self.issuer == other.subject
    }

    pub fn is_named(&self, subject: &[u8]) -> bool {
        self.subject == subject
    }

    pub fn is_alive(&self, now: UnixTime) -> bool {
        self.lifetime.contains(&(now.as_secs() as i64))
    }

    pub fn serves(&self, purpose: Purpose) -> bool {
        let purposes = self.extensions.get(PURPOSES);
        purposes.is_none_or(|purposes| {
            let mut allowed = Elements(purposes).flat_map(Element::parts);
            allowed.any(|allowed| [ANY_PURPOSE, purpose.identifier()].contains(&allowed.body))
        })
    }

    pub fn attributes(&self, party: Party, identifier: &[u8]) -> Vec<Option<Vec<u8>>> {
        let name = match party {
            Party::Subject => &self.subject,
            Party::Issuer => &self.issuer,
        };
        Elements(name)
            .flat_map(Element::parts)
            .filter_map(|attribute| {
                let mut parts = attribute.parts();
                let kind = parts.next().filter(|kind| kind.body == identifier);
                kind.map(|_| parts.next().and_then(Element::text))
            })
            .collect()
    }

    pub fn alternative_names(&self) -> Vec<AlternativeName> {
        const PLAIN: u8 = 0x16;
        let names = self.extensions.get(ALTERNATIVE_NAME).into_iter();
        let names = names.flat_map(|names| Elements(names).flat_map(Element::parts));
        let names = names.filter_map(|name| {
            let kind = match name.tag {
                0x81 => Some(NameKind::Email),
                0x82 => Some(NameKind::Domain),
                0x86 => Some(NameKind::Resource),
                _ => None,
            };
            let text = Element { tag: PLAIN, ..name }.text();
            kind.zip(text)
                .map(|(kind, text)| AlternativeName { kind, text })
        });
        names.collect()
    }
}
