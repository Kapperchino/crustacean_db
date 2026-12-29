mod forge;

use std::{
    collections::HashMap,
    fs,
    io::{Read, Write},
    net::IpAddr,
    sync::LazyLock,
};

use bytes::Bytes;
use crustacean_tls::{
    context::{Context, Unusable},
    settings::Loaded,
    verifier::Refusal,
};
use rustls::Connection;

use crate::forge::{Forge, PASSWORD};

fn file(name: &str) -> Bytes {
    static FILES: LazyLock<HashMap<String, Bytes>> = LazyLock::new(|| {
        let forge = Forge::default();
        let entries = fs::read_dir(forge.path("")).unwrap();
        entries
            .map(|entry| {
                let entry = entry.unwrap();
                let name = entry.file_name().into_string().unwrap();
                (name, fs::read(entry.path()).unwrap().into())
            })
            .collect()
    });
    match name.is_empty() {
        true => Bytes::new(),
        false => FILES[name].clone(),
    }
}

fn loaded(certificate: &str, key: &str, authorities: &str, demands: &str) -> Loaded {
    Loaded {
        certificate: file(certificate),
        key: file(key),
        authorities: file(authorities),
        password: PASSWORD.into(),
        verify_peers: vec![demands.into()],
    }
}

fn context(certificate: &str, key: &str, authorities: &str, demands: &str) -> Context {
    Context::of(&loaded(certificate, key, authorities, demands)).unwrap()
}

fn carry(from: &mut Connection, to: &mut Connection) -> Result<(), rustls::Error> {
    let mut post = Vec::new();
    while from.wants_write() {
        from.write_tls(&mut post).unwrap();
    }
    let mut left = &post[..];
    let mut outcome = Ok(());
    while !left.is_empty() && outcome.is_ok() {
        to.read_tls(&mut left).unwrap();
        outcome = to.process_new_packets().map(drop);
    }
    outcome
}

#[derive(Debug, PartialEq, Eq)]
enum Meeting {
    Trusted,
    Anonymous,
    RefusedByServer(Vec<&'static str>),
    RefusedByClient(Vec<&'static str>),
}

fn reasons(error: rustls::Error) -> Vec<&'static str> {
    Refusal::within(&error).map_or(vec!["other"], Refusal::reasons)
}

fn meet(client: &Context, server: &Context) -> Meeting {
    let far_end: IpAddr = "127.0.0.1".parse().unwrap();
    let (mut client, mut server) = (
        client.calling(far_end).unwrap(),
        server.answering().unwrap(),
    );
    let mut refusal = None;
    while refusal.is_none() && (client.is_handshaking() || server.is_handshaking()) {
        let by_server = carry(&mut client, &mut server).err();
        let by_client = carry(&mut server, &mut client).err();
        refusal = by_server
            .map(|error| Meeting::RefusedByServer(reasons(error)))
            .or(by_client.map(|error| Meeting::RefusedByClient(reasons(error))));
    }
    refusal.unwrap_or_else(|| {
        client.writer().write_all(b"hello").unwrap();
        carry(&mut client, &mut server).unwrap();
        let mut heard = [0; 5];
        server.reader().read_exact(&mut heard).unwrap();
        assert_eq!(&heard, b"hello");
        match server.peer_certificates() {
            Some(_) => Meeting::Trusted,
            None => Meeting::Anonymous,
        }
    })
}

const VALID: &str = "Check.Valid=1";

fn untrusted() -> Vec<&'static str> {
    vec!["preverification failed"]
}

#[test]
fn a_common_root_makes_trust() {
    let server = context("chain.pem", "server.key", "root.pem", VALID);
    let client = context("client.pem", "client.key", "root.pem", VALID);
    assert_eq!(meet(&client, &server), Meeting::Trusted);
    let anonymous = context("", "", "root.pem", VALID);
    assert_eq!(meet(&anonymous, &server), Meeting::Anonymous);
}

#[test]
fn strangers_are_refused() {
    let server = context("chain.pem", "server.key", "root.pem", VALID);
    let refused = |certificate, key| {
        let client = context(certificate, key, "root.pem", VALID);
        assert_eq!(
            meet(&client, &server),
            Meeting::RefusedByServer(untrusted()),
            "{certificate}"
        );
    };
    refused("foreign.pem", "foreign.key");
    refused("expired.pem", "expired.key");
    refused("alone.pem", "alone.key");
    let suspicious = context("client.pem", "client.key", "stranger.pem", VALID);
    let refused = Meeting::RefusedByClient(untrusted());
    assert_eq!(meet(&suspicious, &server), refused);
    let careless = context("client.pem", "client.key", "", "Check.Valid=0");
    assert_eq!(meet(&careless, &server), Meeting::Trusted);
}

#[test]
fn a_certificate_for_clients_does_not_make_a_server() {
    let server = context("client.pem", "client.key", "root.pem", VALID);
    let client = context("client.pem", "client.key", "root.pem", VALID);
    let refused = Meeting::RefusedByClient(untrusted());
    assert_eq!(meet(&client, &server), refused);
}

#[test]
fn an_issuer_without_its_root_is_no_authority() {
    let client = context("client.pem", "client.key", "middle.pem", VALID);
    let server = context("server.pem", "server.key", "root.pem", VALID);
    let refused = Meeting::RefusedByClient(untrusted());
    assert_eq!(meet(&client, &server), refused);
}

#[test]
fn a_missing_issuer_is_taken_from_the_authorities() {
    let client = context("client.pem", "client.key", "root.pem", VALID);
    let server = context("server.pem", "server.key", "both.pem", VALID);
    assert_eq!(meet(&client, &server), Meeting::Trusted);
    let short = context("server.pem", "server.key", "root.pem", VALID);
    let refused = Meeting::RefusedByClient(untrusted());
    assert_eq!(meet(&client, &short), refused);
}

#[test]
fn a_certificate_that_signed_itself_is_its_own_authority() {
    let both = context("alone.pem", "alone.key", "alone.pem", VALID);
    assert_eq!(meet(&both, &both), Meeting::Trusted);
}

#[test]
fn keys_are_read_from_bundles_and_under_a_password() {
    let client = context("client.pem", "client.key", "root.pem", VALID);
    ["bundle.pem", "sealed.key"].iter().for_each(|key| {
        let server = context("bundle.pem", key, "root.pem", VALID);
        assert_eq!(meet(&client, &server), Meeting::Trusted, "{key}");
    });
    let wrong = Loaded {
        password: "wrong".into(),
        ..loaded("chain.pem", "sealed.key", "root.pem", VALID)
    };
    assert!(matches!(Context::of(&wrong), Err(Unusable(_))));
}

#[test]
fn what_does_not_fit_together_is_refused() {
    let refused = |certificate, key, authorities, demands| {
        let context = Context::of(&loaded(certificate, key, authorities, demands));
        assert!(context.is_err(), "{certificate} {key} {demands}");
    };
    refused("server.key", "server.key", "root.pem", VALID);
    refused("chain.pem", "root.pem", "root.pem", VALID);
    refused("chain.pem", "chain.pem", "root.pem", VALID);
    refused("chain.pem", "server.key", "root.pem", "Check.Valid=2");
}

#[test]
fn a_certificate_without_its_key_is_not_shown() {
    let server = context("chain.pem", "server.key", "root.pem", VALID);
    [("client.pem", "server.key"), ("client.pem", "")]
        .iter()
        .for_each(|(certificate, key)| {
            let client = context(certificate, key, "root.pem", VALID);
            assert_eq!(meet(&client, &server), Meeting::Anonymous);
        });
}

#[test]
fn demands_on_names_are_met_or_not() {
    let server = context("chain.pem", "server.key", "root.pem", VALID);
    let judged = |demands: &str| {
        let client = context("client.pem", "client.key", "root.pem", demands);
        meet(&client, &server)
    };
    let met = [
        "CN=server",
        "S.CN=server,I.CN=middle,R.CN=root",
        "Subject.O=Example,Issuer.O=Example Middle,Root.O=Example Root",
        "C=NL,ST=Limburg,L=Town,OU=Servers,UID=s1,DC=example",
        "CN>=ser",
        "CN<=ver",
        r"CN=\73erver",
        "CN=other|CN=server",
        "subjectAltName=DNS:server.example",
        "subjectAltName<=DNS:.example",
        "subjectAltName=EMAIL:post@example",
        "subjectAltName=DNS:post@example",
        "subjectAltName=URI:fdb://server",
        "subjectAltName=IP:fdb://server",
        "CN=other,Check.Valid=0",
    ];
    met.iter().for_each(|demands| {
        assert_eq!(judged(demands), Meeting::Trusted, "{demands}");
    });
    let unmet = [
        ("CN=other", vec!["Cert subject match failure"]),
        ("CN=serve", vec!["Cert subject match failure"]),
        ("CN>=erver", vec!["Cert subject match failure"]),
        ("I.CN=root", vec!["Cert issuer match failure"]),
        ("R.CN=middle", vec!["Root subject match failure"]),
        (
            "subjectAltName=DNS:other",
            vec!["Cert subject match failure"],
        ),
        (
            "subjectAltName=IP:127.0.0.1",
            vec!["Cert subject match failure"],
        ),
        (
            "subjectAltName=server.example",
            vec!["Cert subject match failure"],
        ),
        (
            "CN=other|R.CN=other",
            vec!["Root subject match failure", "Cert subject match failure"],
        ),
    ];
    unmet.into_iter().for_each(|(demands, reasons)| {
        let refused = Meeting::RefusedByClient(reasons);
        assert_eq!(judged(demands), refused, "{demands}");
    });
}

#[test]
fn a_name_that_occurs_twice_meets_no_demand() {
    let client = context("client.pem", "client.key", "root.pem", VALID);
    let judged = |demands| {
        let server = context("chain.pem", "server.key", "root.pem", demands);
        meet(&client, &server)
    };
    assert_eq!(judged("CN=client,O=Example"), Meeting::Trusted);
    let refused = Meeting::RefusedByServer(vec!["Cert subject match failure"]);
    assert_eq!(judged("OU=More"), refused);
}
