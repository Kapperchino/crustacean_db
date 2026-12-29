use std::cell::{Cell, RefCell};

use crustacean_authorization::{
    cache::{Audited, Auditing, Cache, Post, Verdict, Verifier},
    token::Algorithm,
    transcript::Dialect,
};
use crustacean_core::address::Address;
use crustacean_runtime::{
    event::{Detail, Event, Value},
    fault::Fault,
};

struct Checker(Algorithm);

impl Verifier for Checker {
    fn algorithm(&self) -> Option<Algorithm> {
        Some(self.0)
    }

    fn verify(&self, _: &[u8], signature: &[u8]) -> Result<Verdict, Fault> {
        Ok(match signature {
            b"good" => Verdict::Granted,
            _ => Verdict::Refused,
        })
    }
}

struct Gate {
    now: Cell<f64>,
    auditing: Auditing,
    records: RefCell<Vec<String>>,
}

impl Gate {
    fn new(auditing: Auditing) -> Self {
        Self {
            now: Cell::new(100.0),
            auditing,
            records: RefCell::default(),
        }
    }

    fn record(&self, kind: &str, details: &[Detail]) {
        let details = details.iter().map(|detail| match &detail.value {
            Value::Text(text) => String::from_utf8_lossy(text).into_owned(),
            Value::Number(number) => number.to_string(),
            Value::Real(number) => number.to_string(),
        });
        let record = [kind.to_string()].into_iter().chain(details);
        let record = record.collect::<Vec<_>>().join("|");
        self.records.borrow_mut().push(record);
    }

    fn taken(&self) -> Vec<String> {
        self.records.take()
    }
}

impl Post for Gate {
    type Key = Checker;

    fn peer(&self) -> Address {
        "1.2.3.4:5".parse().expect("an address")
    }

    fn timer(&self) -> f64 {
        self.now.get()
    }

    fn key(&self, name: &[u8]) -> Option<Checker> {
        match name {
            b"factored" => Some(Checker(Algorithm::Factored)),
            b"curved" => Some(Checker(Algorithm::Curved)),
            _ => None,
        }
    }

    fn auditing(&self) -> Auditing {
        self.auditing
    }

    fn report(&self, event: Event) {
        self.record(&event.kind.to_string_lossy(), &event.details);
    }

    fn audit(&self, kind: Audited, details: &[Detail]) {
        self.record(&format!("{kind:?}"), details);
    }
}

fn token(key: &str, payload: &str, signature: &str) -> Vec<u8> {
    let header = format!(r#"{{"typ":"JWT","alg":"RS256","kid":"{key}"}}"#);
    let payload = format!("{{{payload}}}");
    [header.as_str(), &payload, signature]
        .map(|part| Dialect::Link.encode(part.as_bytes()))
        .join(".")
        .into_bytes()
}

fn pass(id: &str) -> Vec<u8> {
    let tenants = r#""tenants":["AAAAAAAAAAE=","AAAAAAAAAAI="]"#;
    let payload = format!(r#""iat":90,"nbf":90,"exp":110,"jti":"{id}",{tenants}"#);
    token("factored", &payload, "good")
}

#[test]
fn a_sound_token_opens_its_tenants_until_it_expires() {
    let gate = Gate::new(Auditing::Disabled);
    let mut cache = Cache::new(4);
    let pass = pass("a");
    assert_eq!(cache.validate(&gate, 1, &pass), Ok(Verdict::Granted));
    assert_eq!(cache.validate(&gate, 2, &pass), Ok(Verdict::Granted));
    assert_eq!(gate.taken(), Vec::<String>::new());
    assert_eq!(cache.validate(&gate, 3, &pass), Ok(Verdict::Refused));
    let expected = "Refusal|1.2.3.4:5|TenantTokenMismatch|0x3|0x1 0x2";
    assert_eq!(gate.taken(), [expected]);
    gate.now.set(110.5);
    assert_eq!(cache.validate(&gate, 1, &pass), Ok(Verdict::Refused));
    assert_eq!(gate.taken(), ["Refusal|1.2.3.4:5|ExpiredInCache"]);
}

#[test]
fn unsound_tokens_are_refused_for_the_first_reason() {
    let times = |issued: &str, starts: &str, expires: &str| {
        [("iat", issued), ("nbf", starts), ("exp", expires)]
            .iter()
            .filter(|(_, time)| !time.is_empty())
            .map(|(name, time)| format!(r#""{name}":{time}"#))
            .collect::<Vec<_>>()
            .join(",")
    };
    let sound = format!(r#"{},"tenants":[]"#, times("90", "90", "110"));
    let cases = [
        (token("unknown", "", "good"), "UnknownKey"),
        (token("factored", "", "good"), "NoIssuedAt"),
        (
            token("factored", &times("90", "", ""), "good"),
            "NoExpirationTime",
        ),
        (
            token("factored", &times("90", "", "100"), "good"),
            "Expired",
        ),
        (
            token("factored", &times("90", "", "110"), "good"),
            "NoNotBefore",
        ),
        (
            token("factored", &times("90", "101", "110"), "good"),
            "TokenNotYetValid",
        ),
        (
            token("factored", &times("90", "100", "110"), "good"),
            "NoTenants",
        ),
        (token("curved", &sound, "good"), "ErrorWhileVerifyingToken"),
        (token("factored", &sound, "bad"), "InvalidSignature"),
    ];
    let gate = Gate::new(Auditing::Disabled);
    let mut cache = Cache::new(4);
    cases.iter().for_each(|(text, reason)| {
        assert_eq!(cache.validate(&gate, 1, text), Ok(Verdict::Refused));
        let record = gate.taken().join("\n");
        let expected = format!("Refusal|1.2.3.4:5|{reason}|100|alg=RS256 kid=");
        assert!(record.starts_with(&expected), "{record}");
    });
}

#[test]
fn unreadable_text_is_reported() {
    let gate = Gate::new(Auditing::Disabled);
    let mut cache = Cache::new(4);
    let flaw = "Token does not follow header.payload.signature structure";
    assert_eq!(cache.validate(&gate, 1, b"1111.22"), Ok(Verdict::Refused));
    let expected = format!("InvalidToken|1.2.3.4:5|ParseError|{flaw}|1111.22");
    assert_eq!(gate.taken(), [expected]);
    assert_eq!(cache.validate(&gate, 1, b"#.#.#"), Ok(Verdict::Refused));
    let expected = "InvalidToken|1.2.3.4:5|ParseError|Failed to decode base64 header|#.#";
    assert_eq!(gate.taken(), [expected]);
}

#[test]
fn the_token_that_was_used_longest_ago_is_forgotten() {
    let gate = Gate::new(Auditing::Disabled);
    let mut cache = Cache::new(2);
    let [first, second, third] = ["a", "b", "c"].map(pass);
    [&first, &second, &first, &third]
        .into_iter()
        .for_each(|text| {
            assert_eq!(cache.validate(&gate, 1, text), Ok(Verdict::Granted));
        });
    gate.now.set(120.0);
    let mut reason = |text| {
        assert_eq!(cache.validate(&gate, 1, text), Ok(Verdict::Refused));
        gate.taken().join("").split('|').nth(2).map(str::to_string)
    };
    assert_eq!(reason(&first).as_deref(), Some("ExpiredInCache"));
    assert_eq!(reason(&third).as_deref(), Some("ExpiredInCache"));
    assert_eq!(reason(&second).as_deref(), Some("Expired"));
}

#[test]
fn each_use_is_audited_once_in_a_window() {
    let gate = Gate::new(Auditing::Every(5.0));
    let mut cache = Cache::new(4);
    let pass = pass("a");
    let mut use_for = |tenant| {
        assert_eq!(cache.validate(&gate, tenant, &pass), Ok(Verdict::Granted));
        gate.taken()
    };
    assert_eq!(use_for(1), ["Usage|1.2.3.4:5|0x1|a"]);
    assert_eq!(use_for(1), Vec::<String>::new());
    assert_eq!(use_for(2), ["Usage|1.2.3.4:5|0x2|a"]);
    gate.now.set(105.5);
    assert_eq!(use_for(1), ["Usage|1.2.3.4:5|0x1|a"]);
}
