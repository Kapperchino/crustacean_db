mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    future::poll_fn,
    rc::Rc,
};

use bench::Clock;
use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_encryption::{
    fault::{
        CONNECTION_FAILED, FILE_TOO_LARGE, HTTP_REQUEST_FAILED, INVALID_KMS_CONFIG, KEY_TOO_LONG,
        KEYS_FETCH_FAILED, MALFORMED_RESPONSE, OPERATION_FAILED, VALUE_TOO_LARGE,
    },
    inquiry::{Inquiry, KmsRequest, Reply, UniqueId, WantedKey},
    json::Json,
    key::{CheckValue, DomainId, Grant, KeyAddress, KeyId},
    metadata::Metadata,
    rest::{
        connector::{
            LineEnding, Outside, Policy, Presence, Renewal, RestConnector, Sourcing, TextFile,
            Verbosity,
        },
        letter::{Question, UrlRefresh},
        reading::Response,
        urls::KmsUrl,
    },
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    promise::{Promise, Promised},
};
use futures::{
    FutureExt, StreamExt,
    channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded},
    future::ready,
};

const UNSUPPORTED_PROTOCOL: Fault = Fault::genuine(ErrorCode(1530));
const INVALID_URI: Fault = Fault::genuine(ErrorCode(1526));
const URLS: &str = "/urls";
const TOKENS: &str = "one$/token , two $/token";

#[derive(Clone, Debug, PartialEq, Eq)]
struct Post {
    url: String,
    body: Vec<u8>,
}

struct Town {
    files: RefCell<BTreeMap<String, Vec<u8>>>,
    answers: RefCell<VecDeque<Result<Response, Fault>>>,
    posts: RefCell<Vec<Post>>,
    inbox: RefCell<UnboundedReceiver<KmsRequest>>,
    verbosity: Cell<Verbosity>,
    uncheckable: Cell<Option<Fault>>,
}

#[derive(Clone)]
struct World(Rc<Town>);

struct Contents(Vec<u8>);

impl TextFile for Contents {
    fn size(&self) -> Operation<i64> {
        ready(Ok(self.0.len() as i64)).boxed_local()
    }

    fn read(&self, bytes: i64) -> Operation<Vec<u8>> {
        let contents = self.0[..bytes as usize].to_vec();
        ready(Ok(contents)).boxed_local()
    }
}

impl Outside for World {
    type File = Contents;

    fn next_request(&self) -> Operation<KmsRequest> {
        let town = self.0.clone();
        poll_fn(move |context| town.inbox.borrow_mut().poll_next_unpin(context))
            .map(|request| request.ok_or(Fault::CANCELLED))
            .boxed_local()
    }

    fn policy(&self) -> Policy {
        Policy {
            sourcing: Sourcing::Files,
            urls_file: URLS.into(),
            tokens: TOKENS.into(),
            token_limit: 64,
            tokens_limit: 100,
            line_ending: LineEnding::Stripped,
            renewal: Renewal::Every(600.0),
            key_version: 1,
            newest_key_version: 1,
            metadata_version: 1,
            newest_metadata_version: 1,
            longest_key: 32,
            known_keys_endpoint: "known".into(),
            latest_keys_endpoint: "/latest".into(),
            metadata_endpoint: Bytes::new(),
        }
    }

    fn verbosity(&self) -> Verbosity {
        self.0.verbosity.get()
    }

    fn presence(&self, path: &[u8]) -> Presence {
        let path = String::from_utf8_lossy(path).into_owned();
        match self.0.files.borrow().contains_key(&path) {
            true => Presence::Present,
            false => Presence::Absent,
        }
    }

    fn open(&self, path: &[u8]) -> Operation<Contents> {
        let path = String::from_utf8_lossy(path).into_owned();
        let contents = self.0.files.borrow().get(&path).cloned();
        ready(contents.map(Contents).ok_or(Fault::MISSING)).boxed_local()
    }

    fn post(&self, url: &[u8], body: &[u8]) -> Operation<Response> {
        self.0.posts.borrow_mut().push(Post {
            url: String::from_utf8_lossy(url).into_owned(),
            body: body.to_vec(),
        });
        let answer = self.0.answers.borrow_mut().pop_front();
        ready(answer.unwrap_or(Err(CONNECTION_FAILED))).boxed_local()
    }

    fn check_value(&self, secret: &[u8]) -> Result<CheckValue, Fault> {
        let check = CheckValue(secret.len() as u32);
        self.0.uncheckable.take().map_or(Ok(check), Err)
    }

    fn unique_id(&self) -> UniqueId {
        UniqueId([1, 2])
    }
}

struct Office {
    clock: Clock,
    world: World,
    clients: UnboundedSender<KmsRequest>,
    connector: Rc<RestConnector<Clock, World>>,
}

fn answer(content: &str) -> Response {
    Response {
        status: 200,
        content: content.as_bytes().to_vec(),
    }
}

fn wanted(domain: i64, key: u64) -> WantedKey {
    WantedKey {
        domain: Some(DomainId(domain)),
        key: KeyId(key),
    }
}

impl Office {
    fn open() -> Self {
        let (clients, inbox) = unbounded();
        let files = [
            (URLS, "  http://a/x// \n\n\t\nhttp://b"),
            ("/token", "secret\n\n"),
            ("/large", &"x".repeat(65)),
            ("/half", &"x".repeat(60)),
        ]
        .map(|(path, contents)| (path.to_owned(), contents.as_bytes().to_vec()));
        let world = World(Rc::new(Town {
            files: RefCell::new(files.into()),
            answers: RefCell::default(),
            posts: RefCell::default(),
            inbox: RefCell::new(inbox),
            verbosity: Cell::new(Verbosity::Verbose),
            uncheckable: Cell::default(),
        }));
        let clock = Clock::default();
        Self {
            connector: RestConnector::new(clock.clone(), world.clone()),
            clock,
            world,
            clients,
        }
    }

    fn will_answer(&self, answers: impl IntoIterator<Item = Result<Response, Fault>>) {
        self.world.0.answers.borrow_mut().extend(answers);
    }

    fn posts(&self) -> Vec<String> {
        let posts = self.world.0.posts.take();
        posts.into_iter().map(|post| post.url).collect()
    }

    fn serve(&self) -> Promised<()> {
        Promised::launch(&self.clock, self.connector.clone().serve())
    }

    fn latest(&self, domain: i64) -> Option<Result<Vec<Grant>, Fault>> {
        let promise = Promise::default();
        let promised = promise.promised();
        let request = KmsRequest::LatestKeys(Inquiry {
            wanted: vec![DomainId(domain)],
            trace: None,
            reply: Reply::through(move |outcome| promise.settle(outcome)),
        });
        self.clients.unbounded_send(request).unwrap_or_default();
        promised.outcome()
    }

    fn token_error(&self, details: &str) -> Option<Fault> {
        let work = self.connector.procure_tokens_in(details.as_bytes());
        work.now_or_never().expect("files are ready").err()
    }

    fn read_grants(&self, content: &str) -> Result<Vec<Grant>, Fault> {
        self.connector.read_grants(&answer(content))
    }

    fn read_metadata(&self, content: &str) -> Result<Vec<Metadata>, Fault> {
        self.connector.read_metadata(&answer(content))
    }

    fn addresses(&self) -> Vec<Bytes> {
        self.connector
            .urls()
            .into_iter()
            .map(|url| url.address)
            .collect()
    }
}

const KEYS: &str = r#"{"version":1,"cipher_key_details":[
    {"base_cipher_id":7,"encrypt_domain_id":-2,"base_cipher":"abc","refresh_after_sec":10,"expire_after_sec":-1},
    {"base_cipher_id":18446744073709551615,"encrypt_domain_id":3,"base_cipher":"","refresh_after_sec":0}]"#;

#[test]
fn discovery_trims_urls_and_skips_empty_lines() {
    let office = Office::open();
    let discovery = office.connector.discover_in(URLS.as_bytes());
    assert_eq!(discovery.now_or_never(), Some(Ok(())));
    assert_eq!(office.addresses(), ["http://a/x", "http://b"]);
    let missing = office.connector.discover_in(b"/imaginary");
    assert_eq!(missing.now_or_never(), Some(Err(INVALID_KMS_CONFIG)));
}

#[test]
fn token_files_are_checked_before_they_are_trusted() {
    let office = Office::open();
    assert_eq!(office.token_error(""), Some(INVALID_KMS_CONFIG));
    assert_eq!(office.token_error("abdc/tmp/foo"), Some(OPERATION_FAILED));
    assert_eq!(
        office.token_error("foo$/imaginary"),
        Some(INVALID_KMS_CONFIG)
    );
    assert_eq!(office.token_error("foo$/large"), Some(FILE_TOO_LARGE));
    assert_eq!(office.token_error("a$/half,b$/half"), Some(VALUE_TOO_LARGE));
    assert_eq!(office.token_error(TOKENS), None);
    let tokens = office.connector.tokens();
    let names: Vec<&Bytes> = tokens.keys().collect();
    assert_eq!(names, ["one", "two"]);
    assert!(tokens.values().all(|token| token.value == "secret"));
}

#[test]
fn letters_carry_the_question_and_the_tokens() {
    let office = Office::open();
    assert_eq!(office.token_error("t$/token"), None);
    let letter = |question, refresh, trace| {
        let letter = office.connector.letter(question, refresh, trace);
        String::from_utf8(letter).expect("text")
    };
    let tokens = r#""validation_tokens":[{"token_name":"t","token_value":"secret"}]"#;
    let known = [
        wanted(-2, 7),
        WantedKey {
            domain: None,
            key: KeyId(8),
        },
    ];
    assert_eq!(
        letter(
            Question::KnownKeys(&known),
            UrlRefresh::Wanted,
            Some(UniqueId([1, 255]))
        ),
        format!(
            r#"{{"version":1,"cipher_key_details":[{{"base_cipher_id":7,"encrypt_domain_id":-2}},{{"base_cipher_id":8}}],{tokens},"refresh_kms_urls":true,"debug_uid":"000000000000000100000000000000ff"}}"#
        )
    );
    assert_eq!(
        letter(
            Question::LatestKeys(&[DomainId(5)]),
            UrlRefresh::Unwanted,
            None
        ),
        format!(
            r#"{{"version":1,"cipher_key_details":[{{"encrypt_domain_id":5}}],{tokens},"refresh_kms_urls":false}}"#
        )
    );
    assert_eq!(
        letter(Question::Metadata(&[]), UrlRefresh::Unwanted, None),
        format!(r#"{{"version":1,"blob_metadata_details":[],{tokens},"refresh_kms_urls":false}}"#)
    );
}

#[test]
fn keys_are_read_with_their_terms() {
    let office = Office::open();
    let grants = office
        .read_grants(&format!("{KEYS}}}"))
        .expect("well formed");
    let found: Vec<_> = grants
        .iter()
        .map(|grant| (grant.key.address, grant.refresh_after, grant.expire_after))
        .collect();
    let address = |domain, key| KeyAddress {
        domain: DomainId(domain),
        key: KeyId(key),
    };
    assert_eq!(
        found,
        [
            (address(-2, 7), Some(10), Some(-1)),
            (address(3, u64::MAX), None, None)
        ]
    );
    assert_eq!(grants[0].key.check, CheckValue(3));
    assert!(office.addresses().is_empty());
}

#[test]
fn broken_answers_are_told_apart() {
    let office = Office::open();
    let grants = |content: &str| office.read_grants(content).err();
    let details =
        |detail: &str| grants(&format!(r#"{{"version":1,"cipher_key_details":{detail}}}"#));
    let malformed = [
        "",
        "[]",
        "{}",
        r#"{"version":0,"cipher_key_details":[]}"#,
        r#"{"version":11,"cipher_key_details":[]}"#,
        r#"{"version":"1","cipher_key_details":[]}"#,
        r#"{"version":1,"kms_urls":true}"#,
    ];
    malformed
        .iter()
        .for_each(|content| assert_eq!(grants(content), Some(MALFORMED_RESPONSE), "{content}"));
    let malformed = [
        "true",
        "[12345]",
        r#"[{"base_cipher_id":12345}]"#,
        r#"[{"base_cipher_id":-1,"encrypt_domain_id":1,"base_cipher":""}]"#,
        r#"[{"base_cipher_id":1,"encrypt_domain_id":1,"base_cipher":5}]"#,
    ];
    malformed
        .iter()
        .for_each(|detail| assert_eq!(details(detail), Some(MALFORMED_RESPONSE), "{detail}"));
    let long = "k".repeat(33);
    let long = format!(r#"[{{"base_cipher_id":1,"encrypt_domain_id":1,"base_cipher":"{long}"}}]"#);
    assert_eq!(details(&long), Some(KEY_TOO_LONG));
    let refusal = r#"{"version":1,"error":{"err_msg":"Foo is always bad"}}"#;
    assert_eq!(grants(refusal), Some(KEYS_FETCH_FAILED));
    assert_eq!(office.read_metadata(refusal).err(), Some(KEYS_FETCH_FAILED));
    let refused = Response {
        status: 500,
        content: Vec::new(),
    };
    let refused = office.connector.read_grants(&refused);
    assert_eq!(refused.err(), Some(HTTP_REQUEST_FAILED));
}

#[test]
fn metadata_needs_a_domain_and_a_location() {
    let office = Office::open();
    office.clock.advance(5.0);
    let read = |detail: &str| {
        office.read_metadata(&format!(
            r#"{{"version":1,"blob_metadata_details":[{detail}]}}"#
        ))
    };
    let found = read(
        r#"{"domain_id":4,"base_location":"file://local","partitions":["p","q"],"refresh_after_sec":10,"expire_after_sec":-1}"#,
    );
    let expected = Metadata {
        domain: DomainId(4),
        base: Some("file://local".into()),
        partitions: vec!["p".into(), "q".into()],
        refresh_at: 15.0,
        expire_at: 4.0,
    };
    assert_eq!(found, Ok(vec![expected]));
    let endless = read(r#"{"domain_id":4,"partitions":[]}"#).expect("well formed");
    assert_eq!([endless[0].refresh_at, endless[0].expire_at], [f64::MAX; 2]);
    assert_eq!(read(r#"{"domain_id":4}"#), Err(MALFORMED_RESPONSE));
    assert_eq!(read(r#"{"base_location":"x"}"#), Err(MALFORMED_RESPONSE));
    let mixed = r#"{"domain_id":4,"partitions":["p",5]}"#;
    assert_eq!(read(mixed), Err(OPERATION_FAILED));
}

#[test]
fn an_answer_may_replace_the_known_urls() {
    let office = Office::open();
    let with_urls = |urls: &str| office.read_grants(&format!(r#"{KEYS},"kms_urls":{urls}}}"#));
    assert!(with_urls(r#"["http://foo/bar","http://foo/bar"]"#).is_ok());
    assert_eq!(office.addresses(), ["http://foo/bar", "http://foo/bar"]);
    assert!(with_urls("null").is_ok());
    assert_eq!(office.addresses().len(), 2);
    assert!(with_urls(r#"["http://c",5,"http://d"]"#).is_ok());
    assert_eq!(office.addresses(), ["http://c"]);
}

#[test]
fn a_failing_url_is_tried_last() {
    let office = Office::open();
    let _serving = office.serve();
    let good = || Ok(answer(&format!("{KEYS}}}")));
    office.will_answer([Err(HTTP_REQUEST_FAILED), good()]);
    assert_eq!(office.latest(3).map(|found| found.is_ok()), Some(true));
    assert_eq!(office.posts(), ["http://a/x/latest", "http://b/latest"]);
    office.will_answer([good()]);
    assert_eq!(office.latest(3).map(|found| found.is_ok()), Some(true));
    assert_eq!(office.posts(), ["http://b/latest"]);
    office.will_answer([Ok(answer("{}")), good()]);
    assert_eq!(office.latest(3).map(|found| found.is_ok()), Some(true));
    assert_eq!(office.posts(), ["http://b/latest", "http://a/x/latest"]);
    let standing: Vec<_> = office
        .connector
        .urls()
        .iter()
        .map(|url: &KmsUrl| {
            let failures = [url.failed_responses, url.malformed_responses];
            (url.address.clone(), url.requests, failures)
        })
        .collect();
    assert_eq!(
        standing,
        [
            ("http://b".into(), 3, [0, 1]),
            ("http://a/x".into(), 1, [1, 0])
        ]
    );
}

#[test]
fn a_key_that_cannot_be_checked_counts_as_misread() {
    let office = Office::open();
    let serving = office.serve();
    let good = || Ok(answer(&format!("{KEYS}}}")));
    office.world.0.uncheckable.set(Some(Fault::INTERNAL));
    office.will_answer([good(), good()]);
    assert_eq!(office.latest(3).map(|found| found.is_ok()), Some(true));
    assert_eq!(office.posts(), ["http://a/x/latest", "http://b/latest"]);
    let kinds = office.clock.kinds();
    assert!(kinds.contains(&"KmsRequestRespParseFailure".to_owned()));
    assert_eq!(serving.outcome(), None);
}

#[test]
fn a_url_that_cannot_be_posted_to_gives_way_to_the_next_one() {
    [UNSUPPORTED_PROTOCOL, INVALID_URI]
        .into_iter()
        .for_each(|refusal| {
            let office = Office::open();
            let serving = office.serve();
            office.will_answer([Err(refusal), Ok(answer(&format!("{KEYS}}}")))]);
            assert_eq!(office.latest(3).map(|found| found.is_ok()), Some(true));
            assert_eq!(office.posts(), ["http://a/x/latest", "http://b/latest"]);
            let kinds = office.clock.kinds();
            assert!(kinds.contains(&"KmsRequestError".to_owned()));
            assert_eq!(serving.outcome(), None);
        });
}

#[test]
fn secrets_are_not_printed() {
    let office = Office::open();
    assert_eq!(office.token_error("t$/token"), None);
    let content = KEYS.replace("abc", "hidden") + "}";
    let response = answer(&content);
    let grants = office
        .connector
        .read_grants(&response)
        .expect("well formed");
    let json = Json::try_from(content.as_bytes()).expect("well formed");
    let printed = format!(
        "{:?} {response:?} {grants:?} {json:?}",
        office.connector.tokens()
    );
    assert!(!printed.contains("secret\""), "{printed}");
    assert!(!printed.contains("hidden"), "{printed}");
    assert!(printed.contains("<6 bytes>"), "{printed}");
}

#[test]
fn events_hold_neither_keys_nor_tokens() {
    let office = Office::open();
    let _serving = office.serve();
    let body = KEYS.replace("abc", "hidden") + r#","kms_urls":["http://c"]}"#;
    office.will_answer([Ok(answer("{}")), Ok(answer(&body))]);
    assert_eq!(office.latest(3).map(|found| found.is_ok()), Some(true));
    let told = office.clock.told();
    assert!(told.contains("RESTParseEncryptCipherResponse"), "{told}");
    assert!(told.contains("RESTValidationTokenReadFile"), "{told}");
    assert!(!told.contains("hidden"), "{told}");
    assert!(!told.contains("secret"), "{told}");
}

#[test]
fn the_log_level_decides_how_much_is_told() {
    let extras = [
        "RESTExtractDiscoverKmsUrlsAddUrl",
        "RESTKmsRequestImpl",
        "RESTParseEncryptCipherResponse",
        "RESTParseEncryptCipherResponseStart",
        "RESTKmsRequestFailed",
    ];
    let told = |level: i32| {
        let office = Office::open();
        office.world.0.verbosity.set(Verbosity::from(level));
        let _serving = office.serve();
        let refused = || Err(UNSUPPORTED_PROTOCOL);
        office.will_answer([refused(), refused(), refused(), refused()]);
        office.latest(3);
        let body = format!(r#"{KEYS},"kms_urls":["http://c"]}}"#);
        assert!(office.read_grants(&body).is_ok());
        let kinds = office.clock.kinds();
        let known = |extra: &&&str| kinds.iter().any(|kind| kind == **extra);
        extras.iter().filter(known).count()
    };
    assert_eq!([0, 1, 2, 3].map(told), [0, 1, 3, 5]);
}

#[test]
fn urls_are_discovered_again_when_all_of_them_fail() {
    let office = Office::open();
    let serving = office.serve();
    let broken = || Ok(answer("{}"));
    office.will_answer([broken(), broken(), broken(), broken()]);
    assert_eq!(office.latest(3), Some(Err(KEYS_FETCH_FAILED)));
    assert_eq!(office.posts().len(), 4);
    assert_eq!(office.latest(3), Some(Err(CONNECTION_FAILED)));
    assert_eq!(office.posts().len(), 1);
    let kinds = office.clock.kinds();
    assert!(kinds.contains(&"KmsRequestFailedUnreachable".to_owned()));
    assert_eq!(serving.outcome(), None);
}

#[test]
fn a_refresh_of_the_urls_is_requested_once_per_interval() {
    let office = Office::open();
    let _serving = office.serve();
    let refreshes = || {
        let posts = office.world.0.posts.take();
        let body = Json::try_from(posts[0].body.as_slice()).expect("a letter");
        body.member("refresh_kms_urls").cloned()
    };
    let good = Ok(answer(&format!(r#"{KEYS},"kms_urls":["http://c"]}}"#)));
    office.clock.advance(601.0);
    office.will_answer([good.clone(), good]);
    office.latest(3);
    assert_eq!(refreshes(), Some(Json::Boolean(true)));
    office.latest(3);
    assert_eq!(refreshes(), Some(Json::Boolean(false)));
    assert_eq!(office.clock.now(), 601.0);
}

#[test]
fn a_connector_without_configuration_does_not_start() {
    let office = Office::open();
    office.world.0.files.borrow_mut().remove(URLS);
    assert_eq!(office.serve().outcome(), Some(Err(INVALID_KMS_CONFIG)));
}
