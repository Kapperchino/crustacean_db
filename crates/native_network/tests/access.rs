use std::{
    fs,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as LINK, prelude::BASE64_STANDARD};
use bytes::Bytes;
use crustacean_core::{
    address::{Address, Contact},
    error::ErrorCode,
    version::Version,
};
use crustacean_knobs::book::Knobs;
use crustacean_native_network::{
    access::{AccessRules, Tokens},
    service::{Inbox, Place, Remote},
    station::{Native, NativeNetwork},
};
use crustacean_reactor::{
    journal::Silence,
    reactor::{Pace, Reactor},
};
use crustacean_runtime::{fault::Fault, priority::Priority, tasks::TaskId};
use crustacean_tls::settings::Settings;
use crustacean_transport::{
    entrance::Entrance,
    station::{Role, Station},
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::{AuthorizationToken, PingRequest, SpanContext, TenantInfo, Void},
        proxy::{KeyLocationsReply, KeyLocationsRequest},
    },
    uid::Uid,
};
use ring::{
    rand::SystemRandom,
    signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair},
};

const ORCHARD: i64 = 7;
const HARBOUR: i64 = 8;

struct Signer {
    pair: EcdsaKeyPair,
    random: SystemRandom,
}

impl Signer {
    fn new() -> Self {
        let (random, method) = (SystemRandom::new(), &ECDSA_P256_SHA256_FIXED_SIGNING);
        let encoded = EcdsaKeyPair::generate_pkcs8(method, &random).unwrap();
        let pair = EcdsaKeyPair::from_pkcs8(method, encoded.as_ref(), &random).unwrap();
        Self { pair, random }
    }

    fn published(&self) -> PathBuf {
        let point = &self.pair.public_key().as_ref()[1..];
        let [x, y] = [&point[..32], &point[32..]].map(|half| LINK.encode(half));
        let text = format!(
            r#"{{"keys":[{{"kty":"EC","alg":"ES256","kid":"key","crv":"P-256","x":"{x}","y":"{y}"}}]}}"#
        );
        let name = format!("crustacean-keys-{}-{x}.json", std::process::id());
        let path = std::env::temp_dir().join(name);
        fs::write(&path, text).unwrap();
        path
    }

    fn token(&self, tenant: i64, lifetime: i64) -> Bytes {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let now = now.as_secs() as i64;
        let tenant = BASE64_STANDARD.encode(tenant.to_be_bytes());
        let head = LINK.encode(r#"{"typ":"JWT","alg":"ES256","kid":"key"}"#);
        let claims = LINK.encode(format!(
            r#"{{"iat":{},"nbf":{},"exp":{},"tenants":["{tenant}"]}}"#,
            now - 60,
            now - 60,
            now + lifetime
        ));
        let text = format!("{head}.{claims}");
        let signature = self.pair.sign(&self.random, text.as_bytes()).unwrap();
        format!("{text}.{}", LINK.encode(signature)).into()
    }
}

fn open(reactor: &Reactor, role: Role, place: &str) -> NativeNetwork {
    let own = Contact {
        primary: place.parse::<Address>().unwrap(),
        secondary: None,
    };
    Native::open(
        reactor.clone(),
        role,
        own,
        &Knobs::default(),
        Settings::default(),
    )
}

struct Places {
    locations: Place,
    pings: Place,
}

fn serve(network: &NativeNetwork) -> Places {
    let listening = Entrance(network.clone()).listen(network.station().contact().primary);
    TaskId::spawn(listening, |_| {});
    let locations: Inbox<KeyLocationsRequest> = Inbox::open(network, Priority::DEFAULT_ENDPOINT);
    let pings: Inbox<PingRequest> = Inbox::open(network, Priority::DEFAULT_ENDPOINT);
    let contact = network.station().contact();
    let places = Places {
        locations: Place {
            token: locations.token(),
            contact,
        },
        pings: Place {
            token: pings.token(),
            contact,
        },
    };
    let answering = async move {
        loop {
            let nothing = KeyLocationsReply {
                shards: Vec::new(),
                testing_pairs: Vec::new(),
                server_tags: Vec::new(),
            };
            locations.next().await?.caller.answer(Ok(nothing));
        }
    };
    let echoing = async move {
        loop {
            pings.next().await?.caller.answer(Ok(Void {}));
        }
    };
    TaskId::spawn(answering, |_: Result<(), Fault>| {});
    TaskId::spawn(echoing, |_: Result<(), Fault>| {});
    places
}

async fn located(
    client: &NativeNetwork,
    place: Place,
    tenant: i64,
    token: Option<Bytes>,
) -> Result<(), ErrorCode> {
    let remote: Remote<KeyLocationsRequest> = Remote::at(client, place);
    let answer = remote.ask(|reply| KeyLocationsRequest {
        begin: Bytes::from_static(b"apple"),
        end: None,
        limit: 1,
        reverse: Flag::Off,
        reply,
        span: SpanContext {
            trace: Uid::default(),
            span: 0,
            flags: 0,
        },
        tenant: TenantInfo {
            id: tenant,
            token: token.map(|signed| AuthorizationToken { signed }),
        },
        minimum_tenant_version: Version(-1),
    });
    answer.await.map(drop).map_err(|fault| fault.code)
}

async fn pinged(client: &NativeNetwork, place: Place) -> Result<(), ErrorCode> {
    let remote: Remote<PingRequest> = Remote::at(client, place);
    let answer = remote.ask(|reply| PingRequest { reply });
    answer.await.map(drop).map_err(|fault| fault.code)
}

fn asked<T: 'static>(
    rules: AccessRules,
    questions: impl AsyncFnOnce(NativeNetwork, Places) -> T + 'static,
) -> T {
    let reactor = Reactor::new(Pace::default(), Silence).unwrap();
    let server = open(&reactor, Role::Server, "127.0.0.1:0");
    server.station().restrict(rules);
    let client = open(&reactor, Role::Client, "127.0.0.1:1");
    let places = serve(&server);
    let asking = async move { Ok(questions(client, places).await) };
    reactor.block_on(asking).unwrap().unwrap()
}

fn strangers(key_file: Option<PathBuf>) -> AccessRules {
    AccessRules {
        networks: vec!["10.0.0.0/8".parse().unwrap()],
        key_file,
        ..AccessRules::default()
    }
}

#[test]
fn a_stranger_needs_a_token_for_the_tenant() {
    let (signer, other) = (Signer::new(), Signer::new());
    let path = signer.published();
    let answers = asked(
        strangers(Some(path.clone())),
        async move |client, places| {
            let ask = async |token| located(&client, places.locations, ORCHARD, token).await;
            [
                ask(None).await,
                ask(Some(signer.token(ORCHARD, 60))).await,
                ask(Some(signer.token(HARBOUR, 60))).await,
                ask(Some(signer.token(ORCHARD, -5))).await,
                ask(Some(other.token(ORCHARD, 60))).await,
                ask(Some(Bytes::from_static(b"a.b.c"))).await,
                ask(Some(signer.token(ORCHARD, 60))).await,
            ]
        },
    );
    fs::remove_file(path).unwrap();
    let denied = Err(ErrorCode::PERMISSION_DENIED);
    assert_eq!(
        answers,
        [denied, Ok(()), denied, denied, denied, denied, Ok(())]
    );
}

#[test]
fn a_stranger_reaches_no_internal_service() {
    let answers = asked(strangers(None), async |client, places| {
        [
            pinged(&client, places.pings).await,
            located(&client, places.locations, -1, None).await,
        ]
    });
    assert_eq!(
        answers,
        [
            Err(ErrorCode::UNAUTHORIZED_ATTEMPT),
            Err(ErrorCode::PERMISSION_DENIED)
        ]
    );
}

#[test]
fn friends_and_waived_tokens_open_every_tenant() {
    let friends = asked(AccessRules::default(), async |client, places| {
        [
            pinged(&client, places.pings).await,
            located(&client, places.locations, ORCHARD, None).await,
        ]
    });
    assert_eq!(friends, [Ok(()), Ok(())]);
    let rules = AccessRules {
        tokens: Tokens::Waived,
        ..strangers(None)
    };
    let waived = asked(rules, async |client, places| {
        located(&client, places.locations, ORCHARD, None).await
    });
    assert_eq!(waived, Ok(()));
}
