#[path = "bench/archive.rs"]
mod archive;
#[path = "bench/mod.rs"]
mod bench;

use std::{cell::RefCell, rc::Rc};

use archive::{Archive, Deed, PROTOCOL, VERSION};
use bench::Bench;
use bytes::Bytes;
use crustacean_backup::{
    config::packed_number,
    database::{Database, Dialect, Privilege, Row},
    uid::Uid,
    wire::Writer,
};
use crustacean_cluster_controller::{
    blob::{
        GranuleDesk, Granules, Phase, Restoration, claim_epoch, restore_command, watch_granules,
        watch_restores,
    },
    bulletin::{Chapter, SettingsDesk, Storeroom, watch_settings, watch_storage_servers},
    enlistment::{Assignment, Enlisted, Listing, Roll, watch_classes},
    enquiries::{CensusDesk, Federation, keep_census},
    identity::{NamingDesk, Renown, settle_identity},
    records::{Connection, Records},
    rescue::{Destination, RescueDesk, answer_appeals},
    timekeeping::{Chronicle, Chronology},
};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Operation, Setting},
};
use futures::{FutureExt, executor::block_on, future::ready};

const TIME_FORMAT: &[u8] = b"\xff\x02/timeKeeper/version";
const TIME_DISABLED: &[u8] = b"\xff\x02/timeKeeper/disable";
const MOMENTS: &[u8] = b"\xff\x02/timeKeeper/map/";
const CLASS_FORMAT: &[u8] = b"\xff/processClassChangesVersion";
const CLASSES: &[u8] = b"\xff/processClass/";
const SETTINGS_VERSION: &[u8] = b"\xff/globalConfig/v";
const SETTINGS_HISTORY: &[u8] = b"\xff/globalConfig/h/";
const EPOCH: &[u8] = b"\xff\x02/blobManagerEpoch";
const CLUSTER_ID: &[u8] = b"\xff/clusterIdKey";
const GRANULES: &[u8] = b"\xff/conf/blob_granules_enabled";

fn archive(naps: usize) -> Archive {
    Archive::new(Bench::seeded(3, Setting::Simulated).resting(naps))
}

#[derive(Clone)]
struct Desk {
    archive: Archive,
    enlisted: Vec<Enlisted>,
    destination: Destination,
    granules: Granules,
    phase: Phase,
    durable: Option<Uid>,
    renown: Renown,
    count: Result<(), Fault>,
    appeals: Rc<RefCell<usize>>,
    journal: Rc<RefCell<Vec<Entry>>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Entry {
    Traced(Uid),
    Listed(Vec<Listing>),
    Reassigned(Option<Bytes>, Assignment),
    Reconsidered,
    Published(Vec<Chapter>),
    Released,
    Displayed(Vec<Row>, Vec<Row>),
    GranulesSet(Granules),
    RestorationSet(Restoration),
    Migrated,
    Halted,
    Announced(Uid),
    Counted,
    Relocated,
    Forced,
    Concluded,
}

impl Desk {
    fn over(archive: Archive) -> Self {
        Self {
            archive,
            enlisted: Vec::new(),
            destination: Destination::Here,
            granules: Granules::Enabled,
            phase: Phase(0),
            durable: None,
            renown: Renown::Anonymous,
            count: Ok(()),
            appeals: Rc::default(),
            journal: Rc::default(),
        }
    }

    fn enter(&self, entry: Entry) {
        self.journal.borrow_mut().push(entry);
    }

    fn journal(&self) -> Vec<Entry> {
        self.journal.take()
    }
}

impl Records for Desk {
    type Host = Bench;
    type Database = Archive;

    fn host(&self) -> &Bench {
        &self.archive.bench
    }

    fn database(&self, connection: Connection) -> Archive {
        self.archive.database(connection)
    }

    fn unique_id(&self) -> Uid {
        self.archive.unique_id()
    }

    fn protocol(&self) -> u64 {
        self.archive.protocol()
    }

    fn row_limit(&self) -> usize {
        self.archive.row_limit()
    }
}

impl Chronicle for Desk {
    fn trace(
        &self,
        _transaction: &<Archive as Database>::Transaction,
        id: Uid,
    ) -> Result<(), Fault> {
        self.enter(Entry::Traced(id));
        Ok(())
    }
}

impl Roll for Desk {
    fn list(&self, listings: &[Listing]) {
        self.enter(Entry::Listed(listings.to_vec()));
    }

    fn enlisted(&self) -> Vec<Enlisted> {
        self.enlisted.clone()
    }

    fn reassign(&self, process: Option<&Bytes>, assignment: Assignment) {
        self.enter(Entry::Reassigned(process.cloned(), assignment));
    }

    fn reconsider(&self) -> Result<(), Fault> {
        self.enter(Entry::Reconsidered);
        Ok(())
    }
}

struct Edition(Desk);

impl Drop for Edition {
    fn drop(&mut self) {
        self.0.enter(Entry::Released);
    }
}

impl SettingsDesk for Desk {
    type Edition = Edition;

    fn publish(&self, history: &[Chapter]) -> Result<Edition, Fault> {
        self.enter(Entry::Published(history.to_vec()));
        Ok(Edition(self.clone()))
    }
}

impl Storeroom for Desk {
    type Stock = Entry;

    fn take_stock(&self, servers: &[Row]) -> Result<Entry, Fault> {
        Ok(Entry::Displayed(servers.to_vec(), vec![]))
    }

    fn label(&self, stock: &mut Entry, labels: &[Row]) -> Result<(), Fault> {
        match stock {
            Entry::Displayed(_, details) => details.extend_from_slice(labels),
            other => panic!("{other:?} is no stock"),
        }
        Ok(())
    }

    fn display(&self, stock: Entry) {
        self.enter(stock);
    }
}

impl GranuleDesk for Desk {
    fn granules(&self) -> Granules {
        self.granules
    }

    fn set_granules(&self, granules: Granules) {
        self.enter(Entry::GranulesSet(granules));
    }

    fn set_restoration(&self, restoration: Restoration) {
        self.enter(Entry::RestorationSet(restoration));
    }

    fn phase(&self, _command: &Bytes) -> Result<Phase, Fault> {
        Ok(self.phase)
    }

    fn begin_migration(&self) -> Operation<()> {
        self.enter(Entry::Migrated);
        ready(Ok(())).boxed_local()
    }

    fn halt(&self) -> Result<(), Fault> {
        self.enter(Entry::Halted);
        Ok(())
    }

    fn refusal(&self) -> Bytes {
        Bytes::from_static(b"refused")
    }
}

impl NamingDesk for Desk {
    fn durable(&self) -> Option<Uid> {
        self.durable
    }

    fn renown(&self) -> Renown {
        self.renown
    }

    fn announce(&self, cluster: Uid) {
        self.enter(Entry::Announced(cluster));
    }
}

impl CensusDesk for Desk {
    fn federation(&self) -> Federation {
        Federation::Managing
    }

    fn change(&self) -> Operation<()> {
        futures::future::pending().boxed_local()
    }

    fn count(&self) -> Operation<()> {
        self.enter(Entry::Counted);
        ready(self.count).boxed_local()
    }
}

impl RescueDesk for Desk {
    fn appeal(&self) -> Operation<()> {
        let left = self.appeals.borrow().checked_sub(1);
        self.appeals.replace(left.unwrap_or(0));
        ready(left.map(drop).ok_or(Fault::CANCELLED)).boxed_local()
    }

    fn acknowledge(&self) {}

    fn destination(&self) -> Destination {
        self.destination
    }

    fn relocate(&self) {
        self.enter(Entry::Relocated);
    }

    fn force(&self) {
        self.enter(Entry::Forced);
    }

    fn conclude(&self) {
        self.enter(Entry::Concluded);
    }
}

fn cancelled(work: impl Future<Output = Result<(), Fault>>) {
    assert_eq!(block_on(work), Err(Fault::CANCELLED));
}

fn moment(second: i64) -> Vec<u8> {
    [MOMENTS, packed_number(second).as_ref()].concat()
}

#[test]
fn the_time_keeper_records_the_version_after_conflicts() {
    let chronology = Chronology {
        interval: 10,
        moments: 100,
    };
    let desk = Desk::over(archive(1).conflicting(2));
    cancelled(chronology.keep(desk.clone()));
    let format = desk.archive.row(TIME_FORMAT);
    assert_eq!(format.as_deref(), Some(b"1".as_slice()));
    let recorded = desk.archive.row(&moment(0));
    assert_eq!(recorded, Some(packed_number(VERSION.0)));
    assert_eq!(desk.journal(), []);
}

#[test]
fn a_real_time_keeper_traces_every_attempt() {
    let chronology = Chronology {
        interval: 10,
        moments: 100,
    };
    let bench = Bench::seeded(3, Setting::Real).resting(0);
    let desk = Desk::over(Archive::new(bench));
    cancelled(chronology.keep(desk.clone()));
    assert_eq!(desk.journal(), [Entry::Traced(Uid([7, 1]))]);
    let kinds = [c"TimeKeeperStarted", c"TimeKeeperCommit"];
    assert_eq!(desk.archive.bench.kinds(), kinds);
}

#[test]
fn a_disabled_time_keeper_records_nothing() {
    let chronology = Chronology {
        interval: 10,
        moments: 100,
    };
    let desk = Desk::over(archive(3).with(TIME_DISABLED, b""));
    cancelled(chronology.keep(desk.clone()));
    assert_eq!(desk.archive.keys(), [TIME_DISABLED, TIME_FORMAT]);
}

fn class_key(process: &[u8]) -> Bytes {
    Writer::starting_with(CLASSES).text(process).finish()
}

fn class_value(class: i16, source: i16) -> Bytes {
    let value = Writer::default().u64(PROTOCOL);
    let value = value.bytes(&class.to_le_bytes());
    value.bytes(&source.to_le_bytes()).finish()
}

fn enlisted(process: &'static [u8], initial: i16, current: (i16, i16)) -> Enlisted {
    Enlisted {
        process: Some(Bytes::from_static(process)),
        initial: Assignment {
            class: initial,
            source: 0,
        },
        current: Assignment {
            class: current.0,
            source: current.1,
        },
    }
}

#[test]
fn stored_classes_reach_the_workers_once() {
    let archive = archive(0)
        .with(CLASS_FORMAT, b"1")
        .with(&class_key(b"auto"), &class_value(2, 1))
        .with(&class_key(b"set"), &class_value(3, 2))
        .changing(2);
    let desk = Desk {
        enlisted: vec![
            enlisted(b"auto", 1, (1, 0)),
            enlisted(b"set", 1, (1, 0)),
            enlisted(b"unlisted", 5, (6, 2)),
        ],
        ..Desk::over(archive)
    };
    cancelled(watch_classes(desk.clone()));
    let journal = desk.journal();
    let set = Assignment {
        class: 3,
        source: 2,
    };
    let initial = Assignment {
        class: 5,
        source: 0,
    };
    let expected = [
        Entry::Reassigned(Some(Bytes::from_static(b"set")), set),
        Entry::Reassigned(Some(Bytes::from_static(b"unlisted")), initial),
        Entry::Reconsidered,
    ];
    assert_eq!(journal[1..], expected);
    assert!(matches!(&journal[0], Entry::Listed(listings) if listings.len() == 2));
}

#[test]
fn an_automatic_class_applies_only_to_a_process_without_one() {
    let archive = archive(0)
        .with(CLASS_FORMAT, b"1")
        .with(&class_key(b"auto"), &class_value(2, 1));
    let desk = Desk {
        enlisted: vec![enlisted(b"auto", 0, (0, 0))],
        ..Desk::over(archive)
    };
    cancelled(watch_classes(desk.clone()));
    let automatic = Assignment {
        class: 2,
        source: 1,
    };
    let expected = Entry::Reassigned(Some(Bytes::from_static(b"auto")), automatic);
    assert_eq!(desk.journal()[1], expected);
}

#[test]
fn a_command_line_class_in_the_database_is_refused() {
    let archive = archive(0)
        .with(CLASS_FORMAT, b"1")
        .with(&class_key(b"odd"), &class_value(2, 0));
    let desk = Desk::over(archive);
    let outcome = block_on(watch_classes(desk.clone()));
    assert_eq!(outcome, Err(Fault::INTERNAL));
    assert_eq!(desk.journal(), []);
}

#[test]
fn a_range_that_fills_the_limit_is_refused() {
    let archive = [b"a", b"b", b"c", b"d"]
        .into_iter()
        .fold(archive(0).with(CLASS_FORMAT, b"1"), |archive, process| {
            archive.with(&class_key(process), &class_value(2, 1))
        });
    let outcome = block_on(watch_classes(Desk::over(archive)));
    assert_eq!(outcome, Err(Fault::INTERNAL));
}

#[test]
fn old_class_keys_are_renamed() {
    let id = Uid([1, 2]);
    let old = id.write(Writer::starting_with(CLASSES)).finish();
    let desk = Desk::over(archive(0).with(&old, &class_value(2, 1)));
    cancelled(watch_classes(desk.clone()));
    let renamed = class_key(id.to_string().as_bytes());
    assert_eq!(desk.archive.row(&old), None);
    assert_eq!(desk.archive.row(&renamed), Some(class_value(2, 1)));
    assert_eq!(desk.archive.bench.kinds(), [c"ProcessClassUpgrade"]);
}

fn change(version: i64) -> Vec<u8> {
    let commit = version.to_be_bytes();
    [SETTINGS_HISTORY, commit.as_slice(), b"\0\0"].concat()
}

fn contents(protocol: u64) -> Bytes {
    Writer::default().u64(protocol).bytes(b"changes").finish()
}

fn published(archive: Archive) -> Vec<Chapter> {
    let desk = Desk::over(archive.with(SETTINGS_VERSION, b"v"));
    cancelled(watch_settings(desk.clone()));
    match desk.journal().as_slice() {
        [Entry::Published(history), Entry::Released] => history.clone(),
        other => panic!("one publication expected, not {other:?}"),
    }
}

#[test]
fn the_first_change_of_a_history_only_carries_its_version() {
    let readable = |seed| {
        let archive = Archive::new(Bench::seeded(seed, Setting::Simulated));
        let archive = archive.with(&change(5), &contents(PROTOCOL));
        published(archive.with(&change(9), &contents(PROTOCOL | 1 << 60)))
    };
    let histories: Vec<Vec<Chapter>> = (0..20).map(readable).collect();
    let history = vec![
        Chapter {
            version: Version(5),
            changes: None,
        },
        Chapter {
            version: Version(9),
            changes: Some(contents(PROTOCOL | 1 << 60)),
        },
    ];
    let refresh = vec![Chapter {
        version: Version(i64::MAX),
        changes: None,
    }];
    assert!(histories.contains(&history));
    assert!(
        histories
            .iter()
            .all(|known| [&history, &refresh].contains(&known))
    );
}

#[test]
fn a_publication_is_held_until_the_next_one_or_the_next_change() {
    let archive = archive(0).with(SETTINGS_VERSION, b"v");
    let archive = archive.with(&change(5), &contents(PROTOCOL + 1));
    let desk = Desk::over(archive.conflicting(1).changing(2));
    cancelled(watch_settings(desk.clone()));
    let refresh = || {
        Entry::Published(vec![Chapter {
            version: Version(i64::MAX),
            changes: None,
        }])
    };
    let retried = [refresh(), refresh(), Entry::Released];
    let changed = [Entry::Released, refresh(), Entry::Released];
    assert_eq!(desk.journal(), [retried, changed].concat());
}

#[test]
fn a_change_of_another_protocol_asks_for_a_refresh() {
    let archive = archive(0).with(&change(5), &contents(PROTOCOL + 1));
    let refresh = Chapter {
        version: Version(i64::MAX),
        changes: None,
    };
    assert_eq!(published(archive), [refresh]);
}

#[test]
fn a_versioned_history_without_changes_is_refused() {
    let desk = Desk::over(archive(0).with(SETTINGS_VERSION, b"v"));
    let outcome = block_on(watch_settings(desk));
    assert_eq!(outcome, Err(Fault::INTERNAL));
}

#[test]
fn storage_servers_are_displayed_only_after_the_commit() {
    let archive = archive(0).with(b"\xff/serverList/a", b"1").conflicting(1);
    let desk = Desk::over(archive);
    cancelled(watch_storage_servers(desk.clone()));
    let server = Row {
        key: Bytes::from_static(b"\xff/serverList/a"),
        value: Bytes::from_static(b"1"),
    };
    assert_eq!(desk.journal(), [Entry::Displayed(vec![server], vec![])]);
}

#[test]
fn a_blob_epoch_follows_the_stored_one() {
    let archive = archive(0).conflicting(1);
    assert_eq!(block_on(claim_epoch(archive.clone())), Ok(1));
    assert_eq!(block_on(claim_epoch(archive.clone())), Ok(2));
    let stored = Writer::default().u64(0x0FDB_00B0_7101_0000);
    let stored = stored.version(Version(2)).finish();
    assert_eq!(archive.row(EPOCH), Some(stored));
}

#[test]
fn a_blob_restore_starts_only_with_granules() {
    let begin = |granules, phase| {
        let desk = Desk {
            granules,
            phase: Phase(phase),
            ..Desk::over(archive(0).with(&restore_command(), b"command"))
        };
        cancelled(watch_restores(desk.clone()));
        (desk.journal(), desk.archive.row(&restore_command()))
    };
    let command = Some(Bytes::from_static(b"command"));
    let requested = Entry::RestorationSet(Restoration::Requested);
    let started = vec![Entry::Migrated, Entry::Halted, requested.clone()];
    assert_eq!(begin(Granules::Enabled, 0), (started, command.clone()));
    let refused = Some(Bytes::from_static(b"refused"));
    assert_eq!(begin(Granules::Disabled, 0), (vec![requested], refused));
    let running = vec![Entry::RestorationSet(Restoration::Running)];
    assert_eq!(begin(Granules::Enabled, 5), (running, command.clone()));
    let over = vec![Entry::RestorationSet(Restoration::Over)];
    assert_eq!(begin(Granules::Enabled, 7), (over, command));
}

#[test]
fn a_blob_watch_resets_its_transaction_before_every_attempt() {
    let desk = Desk::over(archive(0).with(GRANULES, b"1").conflicting(1).changing(2));
    cancelled(watch_granules(desk.clone()));
    let attempt = [
        Deed::Reset,
        Deed::Claim(Privilege::SystemKeys),
        Deed::Claim(Privilege::FirstInLine),
        Deed::Watch(Bytes::from_static(GRANULES)),
        Deed::Commit,
    ];
    let expected: Vec<Deed> = [Deed::Begin(Dialect::ReadsItsWrites)]
        .into_iter()
        .chain([attempt.clone(), attempt.clone(), attempt].concat())
        .collect();
    assert_eq!(desk.archive.deeds(), expected);
    let enabled = Entry::GranulesSet(Granules::Enabled);
    assert_eq!(desk.journal(), vec![enabled; 3]);
}

#[test]
fn a_cluster_keeps_the_id_it_has() {
    let settle = |archive: Archive, durable| {
        let desk = Desk {
            durable,
            ..Desk::over(archive)
        };
        let outcome = block_on(settle_identity(desk.clone()));
        (outcome, desk.journal(), desk.archive.row(CLUSTER_ID))
    };
    let stored = |id: Uid| id.write(Writer::default().u64(PROTOCOL)).finish();
    let known = Uid([8, 8]);
    let with_id = || archive(0).with(CLUSTER_ID, &stored(known));
    let named = |id| vec![Entry::Announced(id)];
    let unchanged = (Ok(()), named(known), Some(stored(known)));
    assert_eq!(settle(with_id(), None), unchanged);
    assert_eq!(settle(with_id(), Some(known)), unchanged);
    let on_disk = (Ok(()), named(known), None);
    assert_eq!(settle(archive(0), Some(known)), on_disk);
    let drawn = Uid([7, 2]);
    let fresh = (Ok(()), named(drawn), Some(stored(drawn)));
    assert_eq!(settle(archive(0).conflicting(1), None), fresh);
    let (outcome, journal, _) = settle(with_id(), Some(Uid([9, 9])));
    assert_eq!((outcome, journal), (Err(Fault::INTERNAL), vec![]));
}

#[test]
fn a_named_cluster_is_not_announced_again() {
    let desk = Desk {
        durable: Some(Uid([8, 8])),
        renown: Renown::Named,
        ..Desk::over(archive(0))
    };
    assert_eq!(block_on(settle_identity(desk.clone())), Ok(()));
    assert_eq!(desk.journal(), []);
}

#[test]
fn an_appeal_forces_a_recovery_only_while_commits_hang() {
    let answer = |archive: Archive, destination| {
        let desk = Desk {
            destination,
            appeals: Rc::new(RefCell::new(1)),
            ..Desk::over(archive)
        };
        let outcome = answer_appeals(desk.clone(), 1.0).now_or_never();
        (outcome, desk.journal())
    };
    let healthy = answer(archive(1).conflicting(1), Destination::Here);
    assert_eq!(
        healthy,
        (Some(Err(Fault::CANCELLED)), vec![Entry::Concluded])
    );
    let here = answer(archive(1).hanging(), Destination::Here);
    assert_eq!(here, (None, vec![Entry::Forced]));
    let elsewhere = answer(archive(1).hanging(), Destination::Elsewhere);
    assert_eq!(elsewhere, (None, vec![Entry::Relocated]));
}

#[test]
fn every_probe_conflicts_only_with_itself() {
    let desk = Desk {
        appeals: Rc::new(RefCell::new(1)),
        ..Desk::over(archive(1).conflicting(1))
    };
    let outcome = answer_appeals(desk.clone(), 1.0).now_or_never();
    assert_eq!(outcome, Some(Err(Fault::CANCELLED)));
    let guarded: Vec<Deed> = [1, 2]
        .into_iter()
        .map(|number| Uid([7, number]).write(Writer::starting_with(b"\xff/SC/")))
        .map(|key| KeyRange::single(key.finish()))
        .flat_map(|range| [Deed::GuardReads(range.clone()), Deed::GuardWrites(range)])
        .collect();
    let deeds = desk.archive.deeds().into_iter();
    let guards = deeds.filter(|deed| matches!(deed, Deed::GuardReads(_) | Deed::GuardWrites(_)));
    assert_eq!(guards.collect::<Vec<_>>(), guarded);
}

#[test]
fn a_cluster_that_is_no_longer_managing_ends_no_census() {
    let census = |count| {
        let desk = Desk {
            count,
            ..Desk::over(archive(2))
        };
        (block_on(keep_census(desk.clone())), desk.journal().len())
    };
    let changed = Fault::genuine(ErrorCode(2161));
    assert_eq!(census(Err(changed)), (Err(Fault::CANCELLED), 2));
    assert_eq!(census(Ok(())), (Err(Fault::CANCELLED), 2));
    assert_eq!(census(Err(Fault::IO)), (Err(Fault::IO), 1));
}

#[test]
fn watches_draw_for_the_transaction_that_they_never_use() {
    let settings = Desk::over(archive(0));
    cancelled(watch_settings(settings.clone()));
    let begun = Deed::Begin(Dialect::ReadsItsWrites);
    let expected = [Deed::Discard, begun.clone()];
    assert_eq!(settings.archive.deeds()[..2], expected);
    let classes = Desk::over(archive(0));
    cancelled(watch_classes(classes.clone()));
    assert_eq!(classes.archive.deeds()[..2], [begun, Deed::Discard]);
}
