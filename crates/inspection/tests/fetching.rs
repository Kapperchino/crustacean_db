#[path = "../../management/tests/town/mod.rs"]
mod town;

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::{
    database::Row,
    file::logs::{DESTINATIONS, LOG_RANGES},
    uid::Uid,
    wire::Writer,
};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_inspection::{
    blueprint::{Blueprint, Demand, Distribution, Exempt, Posture, Replication, Scale, load},
    notebook::Notebook,
    patience::{Arrival, before, within},
    settings::{
        Regions, Urgency, Wiggles, consistency_check, consistency_scan, lock, primary_datacenter,
        unfetched, version_epoch, wiggles,
    },
    streams::shared_streams,
};
use crustacean_management::replication::replicas_key;
use crustacean_runtime::{eventual::Eventual, fault::Fault, host::Hosted};
use crustacean_status::settings::Redundancy;
use futures::{executor::block_on, future::pending};
use town::Town;

const PROTOCOL: u64 = 0x0FDB_00B0_7303_0000;
const LOCK: &[u8] = b"\xff/dbLocked";
const EPOCH: &[u8] = b"\xff/versionEpoch";
const SUSPENDED: &[u8] = b"\xff\x02/ConsistencyCheck/Suspend";
const ZONE: &[u8] = b"\xff\x02/healthyZone";
const IGNORED: &[u8] = b"\xff\x02/rebalanceDDIgnored";
const MODE: &[u8] = b"\xff/dataDistributionMode";
const SCALE: Scale = Scale {
    rows: 3,
    versions_per_second: 1_000_000,
};

#[derive(Clone, Default)]
struct Desk {
    town: Town,
    notes: Rc<RefCell<Vec<String>>>,
    lacking: Rc<RefCell<Vec<String>>>,
    regions: Rc<Cell<usize>>,
}

impl Desk {
    fn in_town(rows: &[(&[u8], &[u8])]) -> Self {
        Self {
            town: Town::with(rows),
            ..Self::default()
        }
    }
}

impl Hosted for Desk {
    type Host = Town;

    fn host(&self) -> &Town {
        &self.town
    }
}

impl Notebook for Desk {
    fn note(&self, name: &str, description: &str) {
        let note = format!("{name}: {description}");
        self.notes.borrow_mut().push(note);
    }
    fn lacks(&self, reason: &str) {
        self.lacking.borrow_mut().push(reason.to_owned());
    }
    fn explain(&self, fault: &Fault) -> String {
        fault.code.0.to_string()
    }
}

impl Regions for Desk {
    fn count_replicated(&self, regions: usize) {
        self.regions.set(regions);
    }
}

#[derive(Default)]
struct Draft {
    adopted: Cell<usize>,
    posture: RefCell<Option<Posture>>,
}

impl Draft {
    fn demand() -> Demand {
        Demand {
            redundancy: Redundancy {
                team: 3,
                usable_regions: 2,
            },
            datacenters: vec![Bytes::from_static(b"dc1")],
        }
    }
}

impl Blueprint for Draft {
    fn adopt(&self, rows: &[Row]) -> Demand {
        self.adopted.set(rows.len());
        Self::demand()
    }
    fn adopt_nothing(&self) -> Demand {
        Self::demand()
    }
    fn conclude(&self, posture: Posture) {
        self.posture.replace(Some(posture));
    }
}

fn versioned() -> Writer {
    Writer::default().u64(PROTOCOL)
}

#[test]
fn a_locked_database_names_its_holder() {
    let id = Uid([1, 2]);
    let value = id.write(Writer::starting_with(&[0; 10])).finish();
    let desk = Desk::in_town(&[(LOCK, &value)]);
    let found = block_on(lock(desk.clone(), desk.town.clone())).unwrap();
    assert_eq!(
        found.to_text(),
        br#"{"locked":true,"lock_uid":"00000000000000010000000000000002"}"#
    );
    let desk = Desk::in_town(&[]);
    let found = block_on(lock(desk.clone(), desk.town.clone())).unwrap();
    assert_eq!(found.to_text(), br#"{"locked":false}"#);
}

#[test]
fn a_version_epoch_is_told_as_text() {
    let desk = Desk::in_town(&[(EPOCH, &7_i64.to_le_bytes())]);
    let found = block_on(version_epoch(desk.clone(), desk.town.clone())).unwrap();
    assert_eq!(found.to_text(), br#"{"enabled":true,"epoch":"7"}"#);
    let desk = Desk::in_town(&[]);
    let found = block_on(version_epoch(desk.clone(), desk.town.clone())).unwrap();
    assert_eq!(found.to_text(), br#"{"enabled":false}"#);
}

#[test]
fn a_corrupt_version_epoch_is_still_told_as_enabled() {
    let desk = Desk::in_town(&[(EPOCH, b"short")]);
    let found = block_on(version_epoch(desk.clone(), desk.town.clone())).unwrap();
    assert_eq!(found.to_text(), br#"{"enabled":true}"#);
    assert_eq!(
        desk.lacking.take(),
        ["Unable to retrieve version epoch information (4100)."]
    );
}

#[test]
fn a_suspended_consistency_check_is_noted() {
    let desk = Desk::in_town(&[(SUSPENDED, &[1])]);
    block_on(consistency_check(desk.clone(), desk.town.clone())).unwrap();
    assert_eq!(
        desk.notes.take(),
        ["consistencycheck_disabled: Consistency checker is disabled."]
    );
    let desk = Desk::in_town(&[(SUSPENDED, &[0])]);
    block_on(consistency_check(desk.clone(), desk.town.clone())).unwrap();
    assert!(desk.notes.take().is_empty());
}

#[test]
fn an_unfetched_key_is_printable() {
    assert_eq!(
        unfetched(SUSPENDED),
        r"Timed out trying to fetch `\xff\x02/ConsistencyCheck/Suspend` from the database."
    );
}

#[test]
fn an_expired_deadline_ends_the_search_for_the_primary_datacenter() {
    let desk = Desk::in_town(&[]);
    let found = block_on(primary_datacenter(desk.clone(), desk.town.clone(), 10)).unwrap();
    assert_eq!(found, None);
    assert_eq!(
        desk.notes.take(),
        ["fetch_primary_dc_timeout: Fetching primary DC timed out."]
    );
}

#[test]
fn a_late_answer_is_told_apart() {
    let late: Arrival<()> = block_on(before(&Eventual::ready(()), pending())).unwrap();
    assert_eq!(late, Arrival::Late);
    let expired = block_on(within::<()>(&Town::default(), 5.0, pending())).unwrap_err();
    assert_eq!(expired.code, ErrorCode::TIMED_OUT);
}

#[test]
fn a_scan_setting_is_read_and_reported() {
    let desk = Desk::in_town(&[(b"\xff/consistencyScanInfo", b"set")]);
    let found = block_on(consistency_scan(desk.clone(), desk.town.clone())).unwrap();
    assert_eq!(found.as_deref(), Some(&b"set"[..]));
    assert_eq!(desk.town.events(), ["ConsistencyScanInfoFetcher"]);
}

#[test]
fn both_regions_are_asked_for_their_wiggles() {
    let desk = Desk::in_town(&[(b"\xff/p", b"1")]);
    let keys = [b"\xff/p", b"\xff/r"].map(|key| Bytes::from_static(key));
    let found = block_on(wiggles(desk.town, keys, Urgency::First)).unwrap();
    let primary = Some(Bytes::from_static(b"1"));
    assert_eq!(
        found,
        Wiggles {
            primary,
            remote: None
        }
    );
}

fn stream(begin: &[u8], end: &[u8], id: Uid) -> [(Vec<u8>, Bytes); 2] {
    let logged = [LOG_RANGES, &id.bytes(), begin].concat();
    let shared = Writer::starting_with(DESTINATIONS)
        .u64(PROTOCOL + id.0[0] * 0x100)
        .range(&KeyRange::new(begin.to_vec().into(), end.to_vec().into()).unwrap());
    [
        (logged, versioned().text(end).text(b"").finish()),
        (shared.finish().to_vec(), id.bytes()),
    ]
}

#[test]
fn two_streams_for_one_range_are_noted() {
    let desk = Desk::in_town(&[]);
    [Uid([0, 1]), Uid([1, 1])]
        .into_iter()
        .flat_map(|id| stream(b"a", b"c", id))
        .for_each(|(key, value)| desk.town.put(&key, &value));
    block_on(shared_streams(desk.clone(), desk.town.clone(), 100)).unwrap();
    assert_eq!(
        desk.notes.take(),
        [
            "duplicate_mutation_streams: Backup and DR are not sharing the same stream of \
             mutations for `a` - `c`"
        ]
    );
}

#[test]
fn a_loaded_configuration_describes_its_surroundings() {
    let zone = versioned().text(b"zone").version(Version(3_500_000));
    let desk = Desk::in_town(&[
        (b"\xff/conf/one", b"1"),
        (&replicas_key(b"dc1"), &versioned().i32(3).finish()),
        (ZONE, &zone.finish()),
        (IGNORED, b"\x01"),
        (MODE, &0_i32.to_le_bytes()),
    ]);
    let draft = Draft::default();
    block_on(load(&desk, desk.town.clone(), &draft, SCALE)).unwrap();
    assert_eq!(draft.adopted.get(), 1);
    assert_eq!(
        draft.posture.take(),
        Some(Posture {
            replication: Replication::Full,
            exempt: Some(Exempt {
                zone: Bytes::from_static(b"zone"),
                seconds: 2,
            }),
            unbalanced: Some(Bytes::from_static(b"\x01")),
            distribution: Distribution::Stopped,
        })
    );
}

#[test]
fn a_full_page_of_settings_is_refused() {
    let desk = Desk::in_town(&[
        (b"\xff/conf/1", b"1"),
        (b"\xff/conf/2", b"1"),
        (b"\xff/conf/3", b"1"),
    ]);
    let draft = Draft::default();
    block_on(load(&desk, desk.town.clone(), &draft, SCALE)).unwrap();
    assert_eq!(
        desk.lacking.take(),
        ["Too many configuration parameters set."]
    );
    let posture = draft.posture.take().unwrap();
    assert_eq!(posture.replication, Replication::Lacking);
    assert_eq!((posture.exempt, posture.unbalanced), (None, None));
}
