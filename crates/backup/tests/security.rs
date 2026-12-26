use std::cell::RefCell;

use crustacean_backup::tool::{
    choices::Choice,
    console::Console,
    security::{Secret, credentials, secure},
    settings::{Settings, Stop},
};
use crustacean_runtime::fault::Fault;

#[derive(Default)]
struct Paper(RefCell<String>);

impl Console for Paper {
    fn say(&self, _line: &str) {}
    fn complain(&self, line: &str) {
        self.0.borrow_mut().push_str(line);
    }
    fn reason(&self, _fault: Fault) -> String {
        "why".into()
    }
}

type Applied = Vec<(Secret, String)>;

fn secured(
    choices: &[(Choice, &str)],
    refused: Option<Secret>,
) -> (Result<(), Stop>, Applied, String) {
    let settings = choices
        .iter()
        .fold(Settings::default(), |settings, (choice, text)| {
            settings.with_text(*choice, (*text).into())
        });
    let paper = Paper::default();
    let applied = RefCell::new(Vec::new());
    let outcome = secure(&settings, &paper, |secret, value| {
        applied.borrow_mut().push((secret, value.to_owned()));
        match refused == Some(secret) {
            true => Err(Fault::IO),
            false => Ok(()),
        }
    });
    (outcome, applied.take(), paper.0.take())
}

const EVERY: [(Choice, &str); 5] = [
    (Choice::TlsPeers, "peers"),
    (Choice::TlsKey, "key"),
    (Choice::TlsPassword, "word"),
    (Choice::TlsAuthorities, "ca"),
    (Choice::TlsCertificates, "cert"),
];

#[test]
fn secrets_are_applied_in_order() {
    let (outcome, applied, told) = secured(&EVERY, None);
    let expected = [
        (Secret::Certificates, "cert"),
        (Secret::Authorities, "ca"),
        (Secret::Password, "word"),
        (Secret::Key, "key"),
        (Secret::Peers, "peers"),
    ]
    .map(|(secret, value)| (secret, value.to_owned()));
    assert_eq!(
        (outcome, applied, told.as_str()),
        (Ok(()), expected.into(), "")
    );
}

#[test]
fn a_password_needs_a_key() {
    let choices = [(Choice::TlsPassword, "word"), (Choice::TlsPeers, "")];
    let (outcome, applied, _) = secured(&choices, None);
    assert_eq!((outcome, applied), (Ok(()), Vec::new()));
}

#[test]
fn a_refused_secret_is_explained() {
    let cases = [
        (Secret::Certificates, 1, "certificate path to cert"),
        (Secret::Authorities, 2, "CA path to ca"),
        (Secret::Password, 3, "key path to key"),
        (Secret::Key, 4, "key path to key"),
        (Secret::Peers, 5, "peer verification to peers"),
    ];
    cases.into_iter().for_each(|(secret, count, reason)| {
        let (outcome, applied, told) = secured(&EVERY, Some(secret));
        assert_eq!((outcome, applied.len()), (Err(Stop::Refused), count));
        assert_eq!(told, format!("ERROR: cannot set TLS {reason} (why)\n"));
    });
}

#[test]
fn credentials_come_from_both_places() {
    let settings = Settings {
        credentials: vec!["a".into()],
        ..Settings::default()
    };
    assert_eq!(credentials(&settings, ":b::c:"), ["a", "b", "c"]);
    assert_eq!(credentials(&settings, ""), ["a"]);
}
