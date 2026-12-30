mod bench;
mod town;

use std::{
    collections::BTreeSet,
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{SystemTime, UNIX_EPOCH},
};

use bench::{Bench, place, visit};
use crustacean_core::error::ErrorCode;
use crustacean_native_network::service::Remote;
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};
use crustacean_wire::{
    domain::Flag,
    interface::{
        coordination::EncryptKeyProxyInterface,
        encryption::{
            BaseCipherDetails, BaseCipherKeysByIdsRequest, BaseCipherName,
            HaltEncryptKeyProxyRequest, KeyManagementHealthRequest, LatestBaseCipherKeysRequest,
            LatestBlobMetadataRequest,
        },
    },
    uid::Uid,
};
use futures::future::{Either, select};
use serde_json::{Value, json};
use town::{Program, Town, eventually};

const PROGRAMS: [Program; 2] = [Program::Original, Program::Native];
const TRIAL: [&str; 4] = [
    "--knob_kms_connector_type",
    "FDBPerfKmsConnector",
    "--knob_bg_url",
    "file://granules/",
];
const ENCRYPTED: &str = "single ssd-redwood-1 encryption_at_rest_mode=cluster_aware";
const OPERATOR: Uid = Uid {
    first: 1,
    second: 2,
};

fn guards(town: &Town, member: usize) -> Option<()> {
    let status = town.status();
    let is_recovered = status.pointer("/cluster/recovery_state/name")? == "fully_recovered";
    let roles = town.roles(&status, member);
    (is_recovered && roles.contains("encrypt_key_proxy")).then_some(())
}

fn encrypted(program: Program, knobs: &[&str]) -> (Town, usize) {
    let mut town = Town::configured(&["unset"], knobs, ENCRYPTED);
    town.keeps("before", "proxy");
    let member = town.join_with(program, "encrypt_key_proxy", knobs);
    eventually(90, "the recruitment", || guards(&town, member));
    (town, member)
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn encrypted_data_outlives_the_proxy_and_its_neighbours() {
    PROGRAMS.iter().for_each(|program| {
        let (mut town, member) = encrypted(*program, &TRIAL);
        town.keeps("during", "proxy");
        (0..3).for_each(|round| {
            town.strike(&[0]);
            town.resume(0);
            eventually(90, "the return of the neighbour", || guards(&town, member));
            assert!(town.console("get before").contains("`proxy'"));
            town.strike(&[member]);
            town.keeps("without", &format!("proxy-{round}"));
            town.resume(member);
            eventually(90, "the return", || guards(&town, member));
            assert!(town.console("get during").contains("`proxy'"));
        });
        town.strike(&[0, member]);
        town.resume(member);
        town.resume(0);
        eventually(90, "the return of all", || guards(&town, member));
        assert!(town.console("get without").contains("`proxy-2'"));
        println!("{program:?} keeps encrypted data");
    });
}

#[derive(Debug, PartialEq)]
struct Key {
    domain: i64,
    id: u64,
    secret: Vec<u8>,
    check: u32,
    terms: [i64; 2],
}

fn seconds() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    since.as_secs() as i64
}

fn term(moment: i64, unit: i64) -> i64 {
    match moment {
        i64::MAX => i64::MAX,
        moment => {
            let now = seconds();
            let left = match moment - now {
                left if left > now / 2 => left - now,
                left => left,
            };
            (left + unit / 2) / unit
        }
    }
}

fn keys(details: Vec<BaseCipherDetails>, unit: i64) -> Vec<Key> {
    let mut keys: Vec<Key> = details
        .into_iter()
        .map(|key| Key {
            domain: key.domain,
            id: key.id,
            secret: key.key.to_vec(),
            check: key.check_value,
            terms: [key.refresh_at, key.expire_at].map(|moment| term(moment, unit)),
        })
        .collect();
    keys.sort_by_key(|key| (key.domain, key.id));
    keys
}

type Told = (Result<Vec<Key>, ErrorCode>, Option<ErrorCode>);

const SILENCE: Fault = Fault::genuine(ErrorCode::TIMED_OUT);

async fn patiently<T>(
    bench: &Bench,
    question: &str,
    asked: impl Future<Output = Result<T, Fault>>,
) -> Result<T, Fault> {
    let patience = bench.network.station().pause(15.0, Priority::DEFAULT_DELAY);
    let outcome = match select(Box::pin(asked), patience).await {
        Either::Left((outcome, _)) => outcome,
        Either::Right(_) => Err(SILENCE),
    };
    let told = outcome
        .as_ref()
        .map(drop)
        .map_err(|fault| fault.code.name());
    println!("{question}: {told:?}");
    outcome
}

async fn by_ids(bench: &Bench, proxy: &EncryptKeyProxyInterface, wanted: &[(i64, u64)]) -> Told {
    let remote = Remote::at(&bench.network, place(&proxy.get_keys_by_ids()));
    let asked = remote.ask(|reply| BaseCipherKeysByIdsRequest {
        ciphers: wanted
            .iter()
            .map(|(domain, id)| BaseCipherName {
                domain: *domain,
                id: *id,
            })
            .collect(),
        debug_id: Some(OPERATOR),
        reply,
    });
    match patiently(bench, "keys", asked).await {
        Ok(reply) => (Ok(keys(reply.keys, 600)), reply.error),
        Err(fault) => (Err(fault.code), None),
    }
}

async fn latest(bench: &Bench, proxy: &EncryptKeyProxyInterface, domains: &[i64]) -> Told {
    let remote = Remote::at(&bench.network, place(&proxy.get_latest_keys()));
    let asked = remote.ask(|reply| LatestBaseCipherKeysRequest {
        domains: domains.to_vec(),
        debug_id: None,
        reply,
    });
    match patiently(bench, "keys", asked).await {
        Ok(reply) => (Ok(keys(reply.keys, 600)), reply.error),
        Err(fault) => (Err(fault.code), None),
    }
}

#[derive(Debug, PartialEq)]
struct Answers {
    told: Vec<Told>,
    health: [Flag; 2],
    metadata: Result<usize, ErrorCode>,
    halted: Result<(), ErrorCode>,
}

async fn questioned(bench: Bench) -> Answers {
    let proxy = bench.information.client.encrypt_key_proxy.clone().unwrap();
    let known = [(-2, 3), (5, 6), (5, 24), (77, 4096)];
    let unknown = [(-2, 3), (1, 5_000)];
    let told = vec![
        by_ids(&bench, &proxy, &known).await,
        by_ids(&bench, &proxy, &known[..1]).await,
        by_ids(&bench, &proxy, &unknown).await,
        by_ids(&bench, &proxy, &[]).await,
        latest(&bench, &proxy, &[-2, 0, 1, 23, 4_095, 4_096, 1_000_000_007]).await,
        latest(&bench, &proxy, &[1, 1]).await,
        latest(&bench, &proxy, &[]).await,
    ];
    let remote = Remote::at(&bench.network, place(&proxy.get_health()));
    let health = remote.ask(|reply| KeyManagementHealthRequest { reply });
    let health = patiently(&bench, "health", health).await.unwrap();
    let remote = Remote::at(&bench.network, place(&proxy.get_latest_blob_metadata()));
    let metadata = remote.ask(|reply| LatestBlobMetadataRequest {
        domains: vec![1, 2],
        debug_id: None,
        reply,
    });
    let metadata = patiently(&bench, "metadata", metadata).await;
    let remote = Remote::at(&bench.network, place(&proxy.halt()));
    let halted = remote.ask(|reply| HaltEncryptKeyProxyRequest {
        requester: OPERATOR,
        reply,
    });
    Answers {
        told,
        health: [health.can_connect_to_service, health.can_connect_to_proxy],
        metadata: metadata
            .map(|reply| reply.details.len())
            .map_err(|fault| fault.code),
        halted: patiently(&bench, "halt", halted)
            .await
            .map(drop)
            .map_err(|fault| fault.code),
    }
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn both_answer_every_request_alike() {
    let [original, native] = PROGRAMS.map(|program| {
        let (town, member) = encrypted(program, &TRIAL);
        eventually(60, "a connection to the key server", || {
            let status = town.status();
            let health = status.pointer("/cluster/encryption_at_rest")?;
            println!("{program:?}: {health}");
            Some(())
        });
        thread::sleep(std::time::Duration::from_secs(12));
        let answers = visit(&town, &[member], questioned);
        eventually(60, "the return after the halt", || guards(&town, member));
        town.keeps("after", "halt");
        answers
    });
    assert_eq!(original, native);
    let all: usize = original
        .told
        .iter()
        .flat_map(|(keys, _)| keys)
        .map(Vec::len)
        .sum();
    println!("{all} keys, {original:#?}");
    assert!(all > 10);
}

struct KeyServer {
    port: u16,
    letters: Arc<Mutex<Vec<Value>>>,
}

fn answer(path: &str, letter: &Value, port: u16) -> Value {
    let wanted = letter["cipher_key_details"].as_array().cloned();
    let details = wanted.unwrap_or_default().into_iter().map(|wanted| {
        let domain = wanted["encrypt_domain_id"].as_i64().unwrap();
        let id = wanted["base_cipher_id"].as_u64();
        let id = id.unwrap_or(100 + domain.unsigned_abs() % 10);
        json!({
            "encrypt_domain_id": domain,
            "base_cipher_id": id,
            "base_cipher": format!("a rather secret key number {id:06}"),
            "refresh_after_sec": 300,
            "expire_after_sec": 600,
        })
    });
    assert!(path.starts_with("/keys/"), "{path}");
    json!({
        "version": 1,
        "cipher_key_details": details.collect::<Vec<_>>(),
        "kms_urls": [format!("http://127.0.0.1:{port}")],
    })
}

impl KeyServer {
    fn open() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let letters = Arc::<Mutex<Vec<Value>>>::default();
        let (kept, count) = (letters.clone(), Arc::new(AtomicUsize::new(0)));
        thread::spawn(move || {
            listener.incoming().flatten().for_each(|stream| {
                let (kept, count) = (kept.clone(), count.clone());
                thread::spawn(move || Self::serve(stream, port, &kept, &count));
            });
        });
        Self { port, letters }
    }

    fn serve(stream: TcpStream, port: u16, kept: &Mutex<Vec<Value>>, count: &AtomicUsize) {
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut writer = stream;
        let mut line = String::new();
        while reader.read_line(&mut line).is_ok_and(|bytes| bytes > 0) {
            let path = line.split(' ').nth(1).unwrap_or_default().to_owned();
            let mut length = 0;
            line.clear();
            while reader.read_line(&mut line).is_ok_and(|bytes| bytes > 2) {
                let header = line.to_ascii_lowercase();
                let told = header.strip_prefix("content-length:");
                length = told.map_or(length, |told| told.trim().parse().unwrap());
                line.clear();
            }
            line.clear();
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let letter: Value = serde_json::from_slice(&body).unwrap();
            let number = count.fetch_add(1, Ordering::SeqCst);
            let (status, body) = match number % 5 {
                3 => ("503 Service Unavailable", "{}".to_owned()),
                _ => ("200 OK", answer(&path, &letter, port).to_string()),
            };
            let mut noted = letter;
            noted["path"] = path.into();
            kept.lock().unwrap().push(noted);
            let head = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                body.len()
            );
            let written = writer.write_all(format!("{head}{body}").as_bytes());
            written.unwrap_or_default();
        }
    }

    fn knobs(&self, folder: &PathBuf) -> Vec<String> {
        fs::create_dir_all(folder).unwrap();
        let urls = folder.join("urls");
        fs::write(&urls, format!("http://127.0.0.1:{}/\n", self.port)).unwrap();
        let token = folder.join("token");
        fs::write(&token, "a token").unwrap();
        let named = [
            ("kms_connector_type", "RESTKmsConnector".to_owned()),
            ("rest_kms_allow_not_secure_connection", "true".to_owned()),
            (
                "rest_kms_connector_discover_kms_url_file",
                urls.display().to_string(),
            ),
            (
                "rest_kms_connector_validation_token_details",
                format!("door${}", token.display()),
            ),
            (
                "rest_kms_connector_get_encryption_keys_endpoint",
                "keys/by-id".to_owned(),
            ),
            (
                "rest_kms_connector_get_latest_encryption_keys_endpoint",
                "keys/latest".to_owned(),
            ),
        ];
        let named = named.into_iter();
        named
            .flat_map(|(name, value)| [format!("--knob_{name}"), value])
            .collect()
    }

    fn letters(&self) -> BTreeSet<String> {
        let letters = self.letters.lock().unwrap();
        let plain = letters.iter().map(|letter| {
            let mut letter = letter.clone();
            letter.as_object_mut().unwrap().remove("debug_uid");
            letter.to_string()
        });
        plain.collect()
    }
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn both_write_the_same_letters_to_a_key_server() {
    let [original, native] = PROGRAMS.map(|program| {
        let server = KeyServer::open();
        let folder = std::env::temp_dir().join(format!("crustacean-keys-{}", server.port));
        let knobs = server.knobs(&folder);
        let knobs: Vec<&str> = knobs.iter().map(String::as_str).collect();
        let (mut town, member) = encrypted(program, &knobs);
        server.letters.lock().unwrap().clear();
        town.strike(&[member]);
        town.resume(member);
        eventually(90, "the return", || guards(&town, member));
        town.strike(&[0]);
        town.resume(0);
        eventually(90, "the return of the neighbour", || guards(&town, member));
        assert!(town.console("get before").contains("`proxy'"));
        town.keeps("after", "proxy");
        let letters = server.letters();
        println!("{program:?}: {letters:#?}");
        letters
    });
    assert_eq!(original, native);
    assert!(original.iter().any(|letter| letter.contains("keys/by-id")));
    assert!(original.iter().any(|letter| letter.contains("keys/latest")));
}
