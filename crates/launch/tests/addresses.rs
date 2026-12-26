use crustacean_core::address::{Address, Ip};
use crustacean_launch::{
    addresses::{Coordinators, Doorway, Surroundings, doorways},
    stop::Stop,
};

struct Town;

impl Surroundings for Town {
    fn own_ip(&self) -> Result<Ip, String> {
        Ok(Ip::Four(0x0a00_0001))
    }

    fn resolve(&self, hostname: &str) -> Option<Address> {
        (hostname == "known:4500:tls").then(|| address("10.0.0.2:4500:tls"))
    }
}

fn address(text: &str) -> Address {
    text.parse().expect("a readable address")
}

fn opened(public: &[&str], listened: &[&str]) -> Result<Vec<Doorway>, String> {
    let coordinators = Coordinators {
        addresses: vec![address("10.0.0.1:4500")],
        hostnames: vec!["known:4500:tls".into(), "unknown:1".into()],
    };
    let owned = |texts: &[&str]| {
        texts
            .iter()
            .map(|text| text.to_string())
            .collect::<Vec<_>>()
    };
    let opened = doorways(&Town, &coordinators, &owned(public), &owned(listened));
    opened.map_err(|stop| match stop {
        Stop::Refused { complaint, .. } => complaint,
        other => panic!("{other:?}"),
    })
}

fn doorway(public: &str, listened: &str) -> Doorway {
    Doorway {
        public: address(public),
        listened: address(listened),
    }
}

#[test]
fn processes_listen_at_their_public_address_unless_told_otherwise() {
    let same = doorway("10.0.0.3:1", "10.0.0.3:1");
    assert_eq!(opened(&["10.0.0.3:1"], &[]), Ok(vec![same]));
    let other = doorway("10.0.0.3:1", "0.0.0.0:2");
    assert_eq!(opened(&["10.0.0.3:1"], &["0.0.0.0:2"]), Ok(vec![other]));
    let own = doorway("10.0.0.1:7:tls", "10.0.0.1:7:tls");
    assert_eq!(opened(&["auto:7:tls"], &["public"]), Ok(vec![own]));
}

#[test]
fn two_addresses_differ_in_encryption() {
    let both = opened(&["10.0.0.3:1", "10.0.0.3:2:tls"], &[]);
    assert_eq!(both.map(|both| both.len()), Ok(2));
    let alike = opened(&["10.0.0.3:1", "10.0.0.3:2"], &[]);
    assert!(alike.is_err_and(|it| it.contains("only one public address of each TLS state")));
}

#[test]
fn unusable_addresses_are_refused() {
    [
        (&["x"][..], &[][..], "Could not parse network address `x'"),
        (
            &["auto:x"],
            &[],
            "automatically from `auto:x': Connection string invalid",
        ),
        (&["0.0.0.0:0"], &[], "0.0.0.0:0 is not a valid IP address"),
        (
            &["10.0.0.3:1"],
            &["y"],
            "Could not parse network address `y'",
        ),
        (
            &["10.0.0.3:1"],
            &["10.0.0.3:1:tls"],
            "TLS state of listen address",
        ),
        (
            &["10.0.0.3:1"],
            &["public", "public"],
            "should be equal to the number",
        ),
        (&["1.1.1.1:1", "1.1.1.1:2", "1.1.1.1:3"], &[], "maximum 2"),
        (
            &["10.0.0.1:4500:tls"],
            &[],
            "does not match in coordinator list",
        ),
        (
            &["10.0.0.2:4500"],
            &[],
            "does not match in coordinator list",
        ),
    ]
    .into_iter()
    .for_each(|(public, listened, expected)| {
        let refused = opened(public, listened).expect_err("the address is unusable");
        assert!(refused.contains(expected), "{refused}");
    });
}
