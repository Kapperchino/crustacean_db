use std::{collections::BTreeSet, str::FromStr};

use crate::certificate::{Certificate, NameKind, Party};

const SPECIAL: &[u8] = b" \"#+,;<=>|\\";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Malformed;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Field {
    Attribute(&'static [u8]),
    AlternativeName,
}

impl Field {
    fn named(name: &[u8]) -> Result<Self, Malformed> {
        match name {
            b"CN" => Ok(Self::Attribute(&[0x55, 4, 3])),
            b"C" => Ok(Self::Attribute(&[0x55, 4, 6])),
            b"L" => Ok(Self::Attribute(&[0x55, 4, 7])),
            b"ST" => Ok(Self::Attribute(&[0x55, 4, 8])),
            b"O" => Ok(Self::Attribute(&[0x55, 4, 10])),
            b"OU" => Ok(Self::Attribute(&[0x55, 4, 11])),
            b"UID" => Ok(Self::Attribute(&[
                0x09, 0x92, 0x26, 0x89, 0x93, 0xF2, 0x2C, 0x64, 1, 1,
            ])),
            b"DC" => Ok(Self::Attribute(&[
                0x09, 0x92, 0x26, 0x89, 0x93, 0xF2, 0x2C, 0x64, 1, 25,
            ])),
            b"subjectAltName" => Ok(Self::AlternativeName),
            _ => Err(Malformed),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Fit {
    Exact,
    Prefix,
    Suffix,
}

impl Fit {
    fn admits(self, sought: &[u8], found: &[u8]) -> bool {
        let sought: Vec<u8> = sought
            .iter()
            .flat_map(|byte| char::from(*byte).to_string().into_bytes())
            .collect();
        match self {
            Self::Exact => found == sought,
            Self::Prefix => found.starts_with(&sought),
            Self::Suffix => found.ends_with(&sought),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Criterion {
    field: Field,
    fit: Fit,
    value: Vec<u8>,
}

impl Criterion {
    fn admits(&self, certificate: &Certificate, party: Party) -> bool {
        match self.field {
            Field::Attribute(identifier) => match &certificate.attributes(party, identifier)[..] {
                [Some(only)] => self.fit.admits(&self.value, only),
                _ => false,
            },
            Field::AlternativeName => self.admits_a_name(certificate),
        }
    }

    fn admits_a_name(&self, certificate: &Certificate) -> bool {
        let colon = self.value.iter().position(|byte| *byte == b':');
        colon.is_some_and(|colon| {
            let (prefix, value) = (&self.value[..colon], &self.value[colon + 1..]);
            let names = certificate.alternative_names();
            let mut eligible = names.iter().filter(|name| match name.kind {
                NameKind::Email => [&b"EMAIL"[..], b"DNS"].contains(&prefix),
                NameKind::Domain => prefix == b"DNS",
                NameKind::Resource => [&b"URI"[..], b"IP"].contains(&prefix),
            });
            !value.is_empty() && eligible.any(|name| self.fit.admits(value, &name.text))
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Check {
    #[default]
    Demanded,
    Waived,
}

impl Check {
    fn read(value: &[u8]) -> Result<Self, Malformed> {
        match value {
            b"1" => Ok(Self::Demanded),
            b"0" => Ok(Self::Waived),
            _ => Err(Malformed),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Mismatch {
    Issuer,
    Root,
    Subject,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Rule {
    subject: BTreeSet<Criterion>,
    issuer: BTreeSet<Criterion>,
    root: BTreeSet<Criterion>,
    validity: Check,
}

fn pieces(text: &[u8], separator: u8) -> Vec<&[u8]> {
    let mut pieces = Vec::new();
    let (mut begin, mut place) = (0, 0);
    while place < text.len() {
        place += match text[place] {
            b'\\' => 2,
            byte => {
                if byte == separator {
                    pieces.push(&text[begin..place]);
                    begin = place + 1;
                }
                1
            }
        };
    }
    pieces.push(&text[begin..]);
    pieces
}

fn unescaped(text: &[u8]) -> Result<Vec<u8>, Malformed> {
    let digit = |byte: &u8| char::from(*byte).to_digit(16);
    let is_raw = matches!(text.first(), None | Some(b'#' | b' '));
    let (mut rest, mut value, mut spaces) = (text, Vec::new(), 0);
    while let Some((first, others)) = rest.split_first() {
        let (byte, left) = match (first, others) {
            (b'\\', [special, left @ ..]) if SPECIAL.contains(special) => Ok((*special, left)),
            (b'\\', [high, low, left @ ..]) => {
                let digits = digit(high).zip(digit(low)).ok_or(Malformed)?;
                Ok(((digits.0 * 16 + digits.1) as u8, left))
            }
            (b'\\' | b'"' | b'+' | b',' | b';' | b'<' | b'>' | 0, _) => Err(Malformed),
            (plain, left) => Ok((*plain, left)),
        }?;
        spaces = match first {
            b' ' => spaces + 1,
            _ => 0,
        };
        value.push(byte);
        rest = left;
    }
    (!is_raw && spaces == 0).then_some(value).ok_or(Malformed)
}

impl Rule {
    fn read(text: &[u8]) -> Result<Self, Malformed> {
        let terms = pieces(text, b',');
        let terms = match terms.split_last() {
            Some((last, others)) if last.is_empty() => others,
            _ => &terms,
        };
        terms.iter().try_fold(Self::default(), Self::with)
    }

    fn with(self, term: &&[u8]) -> Result<Self, Malformed> {
        let equals = term.iter().position(|byte| *byte == b'=');
        let equals = equals.ok_or(Malformed)?;
        let (name, value) = (&term[..equals], &term[equals + 1..]);
        let (name, fit) = match name.split_last() {
            Some((b'>', name)) => (name, Fit::Prefix),
            Some((b'<', name)) => (name, Fit::Suffix),
            _ => (name, Fit::Exact),
        };
        match (name, fit) {
            (b"Check.Valid", Fit::Exact) => Ok(Self {
                validity: Check::read(value)?,
                ..self
            }),
            (b"Check.Unexpired", Fit::Exact) => Check::read(value).map(|_| self),
            _ => self.demanding(name, fit, value),
        }
    }

    fn demanding(mut self, name: &[u8], fit: Fit, value: &[u8]) -> Result<Self, Malformed> {
        let dot = name.iter().position(|byte| *byte == b'.');
        let (scope, name) = dot.map_or((&b"S"[..], name), |dot| (&name[..dot], &name[dot + 1..]));
        let criteria = match scope {
            b"S" | b"Subject" => Ok(&mut self.subject),
            b"I" | b"Issuer" => Ok(&mut self.issuer),
            b"R" | b"Root" => Ok(&mut self.root),
            _ => Err(Malformed),
        }?;
        criteria.insert(Criterion {
            field: Field::named(name)?,
            fit,
            value: unescaped(value)?,
        });
        Ok(self)
    }

    fn mismatch(&self, leaf: &Certificate, root: &Certificate) -> Option<Mismatch> {
        let unmet = |criteria: &BTreeSet<Criterion>, certificate, party| {
            let mut criteria = criteria.iter();
            !criteria.all(|criterion| criterion.admits(certificate, party))
        };
        let mismatches = [
            (unmet(&self.subject, leaf, Party::Subject)).then_some(Mismatch::Subject),
            (unmet(&self.issuer, leaf, Party::Issuer)).then_some(Mismatch::Issuer),
            (unmet(&self.root, root, Party::Subject)).then_some(Mismatch::Root),
        ];
        mismatches.into_iter().flatten().next()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scrutiny {
    Full,
    None,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Policy(Vec<Rule>);

impl FromStr for Policy {
    type Err = Malformed;

    fn from_str(text: &str) -> Result<Self, Malformed> {
        let rules = pieces(text.as_bytes(), b'|').into_iter().map(Rule::read);
        rules.collect::<Result<_, _>>().map(Self)
    }
}

impl Policy {
    pub fn read(texts: &[String]) -> Result<Self, Malformed> {
        let policies: Vec<Self> = texts
            .iter()
            .map(|text| text.parse())
            .collect::<Result<_, _>>()?;
        Ok(Self(
            policies.into_iter().flat_map(|policy| policy.0).collect(),
        ))
    }

    pub fn scrutiny(&self) -> Scrutiny {
        match self.0.iter().any(|rule| rule.validity == Check::Waived) {
            true => Scrutiny::None,
            false => Scrutiny::Full,
        }
    }

    pub fn admits(&self, leaf: &Certificate, root: &Certificate) -> Result<(), BTreeSet<Mismatch>> {
        let verdicts: Vec<Option<Mismatch>> = self
            .0
            .iter()
            .map(|rule| rule.mismatch(leaf, root))
            .collect();
        match verdicts.is_empty() || verdicts.contains(&None) {
            true => Ok(()),
            false => Err(verdicts.into_iter().flatten().collect()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn well_formed_rules_are_read() {
        let texts = [
            "",
            "Check.Valid=1",
            "Check.Valid=0,",
            "Check.Unexpired=0,Check.Valid=1",
            "CN=a",
            "S.CN=a,I.O=b c,R.OU=d",
            "Subject.CN>=a,Issuer.CN<=b,Root.DC=x",
            r"CN=a\,b\|c\=\2C",
            "subjectAltName=DNS:host",
            "UID=x=y",
            "CN=a|O=b|",
        ];
        texts.iter().for_each(|text| {
            assert!(text.parse::<Policy>().is_ok(), "{text}");
        });
    }

    #[test]
    fn malformed_rules_are_refused() {
        let texts = [
            ",",
            "CN",
            "CN=",
            "=a",
            "CN= a",
            "CN=a ",
            "CN=#61",
            "CN=a,,O=b",
            "cn=a",
            "X.CN=a",
            "S.I.CN=a",
            "Check.Valid=2",
            "Check.Valid=",
            "Check.Valid=11",
            "Check.Valid>=1",
            "Check.Other=1",
            "CN=a+O=b",
            r"CN=a\",
            r"CN=a\6",
            r"CN=a\zz",
            "CN=a\"b",
        ];
        texts.iter().for_each(|text| {
            assert_eq!(text.parse::<Policy>(), Err(Malformed), "{text}");
        });
    }

    #[test]
    fn escapes_stand_for_their_characters() {
        assert_eq!(unescaped(br"a\,b\|\ "), Ok(b"a,b| ".to_vec()));
        assert_eq!(unescaped(br"\41\62c"), Ok(b"Abc".to_vec()));
    }

    #[test]
    fn one_waived_check_waives_them_all() {
        let policy: Policy = "CN=a|Check.Valid=0".parse().unwrap();
        assert_eq!(policy.scrutiny(), Scrutiny::None);
        let policy: Policy = "CN=a|Check.Unexpired=0".parse().unwrap();
        assert_eq!(policy.scrutiny(), Scrutiny::Full);
    }
}
