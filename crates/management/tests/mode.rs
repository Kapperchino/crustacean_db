use std::cell::RefCell;

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_management::mode::{
    Clerk, Complaint, ProxyLimits, Settings, build, is_complete, name, settings_of,
};
use crustacean_runtime::{event::Event, fault::Fault};

#[derive(Default)]
struct Desk {
    messages: RefCell<Vec<String>>,
    events: RefCell<Vec<Event>>,
}

impl Clerk for Desk {
    fn lock(&self) -> Bytes {
        Bytes::from_static(b"lock")
    }
    fn proxy_limits(&self) -> ProxyLimits {
        ProxyLimits {
            usual_grv: 1,
            usual_commit: 3,
            most_grv: 4,
            commit_per_grv: 3,
        }
    }
    fn exclusion(&self, address: &[u8]) -> Option<Bytes> {
        address
            .starts_with(b"1.")
            .then(|| [b"excluded/", address].concat().into())
    }
    fn regions(&self, description: &[u8]) -> Result<Bytes, Fault> {
        Ok(Bytes::copy_from_slice(description))
    }
    fn filters_localities(&self, filter: &[u8]) -> bool {
        filter == b"0" || filter.contains(&b':')
    }
    fn announce(&self, message: &[u8]) {
        self.messages
            .borrow_mut()
            .push(String::from_utf8_lossy(message).into_owned());
    }
    fn report(&self, event: Event) {
        self.events.borrow_mut().push(event);
    }
}

fn found(mode: &str) -> Vec<(String, String)> {
    let settings = settings_of(mode.as_bytes(), &Desk::default()).unwrap();
    settings
        .iter()
        .map(|(key, value)| {
            let key = key.strip_prefix(b"\xff/conf/").unwrap_or(key);
            [key, value].map(|text| String::from_utf8_lossy(text).into_owned())
        })
        .map(|[key, value]| (key, value))
        .collect()
}

fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    expected
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect()
}

fn built(modes: &str) -> (Result<(), Complaint>, Settings) {
    let mut settings = Settings::new();
    let modes = modes.split(' ').map(str::as_bytes);
    let outcome = build(modes, &mut settings, &Desk::default()).unwrap();
    (outcome, settings)
}

#[test]
fn a_mode_becomes_settings() {
    [
        ("new", &[("initialized", "1")][..]),
        ("ssd-1", &[("log_engine", "0"), ("storage_engine", "0")]),
        (
            "ssd-redwood-1",
            &[("log_engine", "2"), ("storage_engine", "3")],
        ),
        ("memory", &[("log_engine", "2"), ("storage_engine", "1")]),
        ("logs=5", &[("logs", "5")]),
        ("logs=five", &[]),
        ("anything:=x=y", &[("anything", "x=y")]),
        (
            "storage_engine=ssd-rocksdb-v1:p=v",
            &[("storage_engine", "5")],
        ),
        ("storage_engine=other", &[]),
        ("tenant_mode=required_experimental", &[("tenant_mode", "2")]),
        (
            "storage_migration_type=gradual",
            &[("storage_migration_type", "3")],
        ),
        ("storage_migration_type=", &[]),
        ("perpetual_storage_wiggle=2", &[]),
        (
            "perpetual_storage_wiggle_locality=a:b",
            &[("perpetual_storage_wiggle_locality", "a:b")],
        ),
        (
            "proxies=8",
            &[("commit_proxies", "6"), ("grv_proxies", "2")],
        ),
        (
            "proxies=-1",
            &[("commit_proxies", "3"), ("grv_proxies", "1")],
        ),
        ("proxies=1", &[]),
        (
            "exclude=1.2,x,1.3,",
            &[("excluded/1.2", ""), ("excluded/1.3", "")],
        ),
        ("quintuple", &[]),
    ]
    .iter()
    .for_each(|(mode, expected)| assert_eq!(found(mode), pairs(expected), "{mode}"));
}

#[test]
fn a_policy_is_stored_as_upstream_stores_it() {
    let (outcome, settings) = built("double ssd");
    assert_eq!(outcome, Ok(()));
    assert!(is_complete(&settings));
    let policy = [
        &b"\x01\x00\x01\x62\xb0\x00\xdb\x0f"[..],
        b"\x06\x00\x00\x00Across\x06\x00\x00\x00zoneid\x02\x00\x00\x00\x03\x00\x00\x00One",
    ]
    .concat();
    assert_eq!(settings[&name(b"storage_replication_policy")], policy);
    let (_, remote) = built("remote_default");
    assert_eq!(
        remote[&name(b"remote_log_policy")],
        &b"\x01\x00\x01\x62\xb0\x00\xdb\x0f\x04\x00\x00\x00None"[..]
    );
    let (_, counted) = built("storage_replicas:=2");
    assert_eq!(counted[&name(b"storage_replication_policy")], policy);
}

#[test]
fn a_faulty_configuration_is_refused() {
    assert_eq!(built("ssd memory").0, Err(Complaint::Conflicting));
    assert_eq!(built("ssd quintuple").0, Err(Complaint::Unknown));
    assert_eq!(built("tss new count=1").0, Err(Complaint::Incomplete));
    assert_eq!(built("tss").0, Err(Complaint::Incomplete));
    let (outcome, tested) = built("tss new count=1 storage_engine=ssd-2");
    assert_eq!(outcome, Ok(()));
    assert_eq!(
        tested,
        Settings::from([
            (name(b"tss_count"), Bytes::from_static(b"1")),
            (name(b"tss_storage_engine"), Bytes::from_static(b"2")),
        ])
    );
}

#[test]
fn a_number_that_is_none_is_an_unknown_error() {
    let refused = settings_of(b"blob_granules_enabled=yes", &Desk::default());
    assert_eq!(refused, Err(Fault::genuine(ErrorCode::UNKNOWN_ERROR)));
}
