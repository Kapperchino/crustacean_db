#[path = "../../log/tests/bench/mod.rs"]
mod bench;

use std::{cell::RefCell, rc::Rc};

use bench::{Bench, ID, Reel, Rig, Setup, finish, frame, packet};
use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log::{
    edition::{Edition, Recognition, Records, StreamEnds},
    founding::Founding,
    generation::{Generation, SpillType},
    identity::LogId,
    keys::{FORMAT, Field, Method, RECOVERY_LOCATION},
    registry::Registry,
    replay::Replay,
    restoration::{Heir, Remnant, Restoration},
    spill::Spill,
    station::Milestone,
};
use crustacean_old_log::release::Release;
use crustacean_runtime::{event::Event, fault::Fault, host::Operation, promise::Promised};
use crustacean_storage::location::Location;
use futures::FutureExt;

const PAYLOAD: &[u8] = b"a mutation";

struct Reader {
    rig: Rc<Rig>,
    passed_on: Rc<RefCell<usize>>,
}

impl Heir for Reader {
    fn adopt_encryption(&self, _mode: &[u8]) {
        unreachable!("old servers store no encryption mode")
    }

    fn quit_simulation(&self) {}

    fn pass_on(&self) -> Operation<()> {
        *self.passed_on.borrow_mut() += 1;
        Promised::settled(Err(Fault::genuine(ErrorCode::WORKER_REMOVED))).boxed_local()
    }

    fn revive(&self, remnant: &Remnant) {
        let era = self.rig.succeed(remnant.id);
        era.shared.registry.enroll(era.clone());
    }

    fn rejoin(&self, _id: LogId) {}

    fn abandoned(&self) -> Operation<()> {
        Promised::never().boxed_local()
    }

    fn resume(&self, _id: LogId) {}

    fn register(&self) {}
}

fn tag() -> Tag {
    Tag {
        locality: Locality(0),
        id: 3,
    }
}

fn setup(release: Release) -> Setup {
    Setup {
        spill_type: match release {
            Release::SixZero => SpillType::Value,
            Release::SixTwo => SpillType::Reference,
        },
        tags: vec![tag()],
        edition: release.edition(),
        ..Setup::default()
    }
}

fn founded(release: Release) -> Rig {
    let rig = Rig::new(setup(release));
    rig.era.marks.locality.set(Locality(0));
    rig.era.shared.registry.enroll(rig.era.clone());
    rig.era.shared.registry.append_to_spill(ID);
    finish(Founding(rig.era.clone()).run());
    rig
}

fn write(rig: &Rig, version: i64) {
    let (era, version) = (&rig.era, Version(version));
    let messages = packet(&[frame(&[tag()], PAYLOAD)]);
    era.record(version, &messages);
    era.enqueue(version, messages.bytes().clone());
    era.reach(Milestone::Version, version);
    era.reach(Milestone::QueueCommitted, version);
    era.shared.commits.set(version);
}

fn spill(rig: &Rig, until: i64) {
    finish(
        Spill {
            generation: rig.era.clone(),
            until: Version(until),
        }
        .run(),
    );
}

fn stored(rig: &Rig, prefix: &[u8]) -> usize {
    let rows = rig.shelf.0.borrow();
    rows.keys().filter(|key| key.starts_with(prefix)).count()
}

fn restore(release: Release, rig: &Rig) -> (Result<(), Fault>, Rc<Rig>, usize) {
    let next = Rc::new(Rig::reopen(
        setup(release),
        rig.shelf.clone(),
        rig.tape.clone(),
    ));
    let passed_on = Rc::default();
    let heir = Reader {
        rig: next.clone(),
        passed_on: Rc::clone(&passed_on),
    };
    let restoration = Restoration {
        shared: next.era.shared.clone(),
        heir: Box::new(heir),
    };
    let restored = restoration.run().now_or_never();
    let count = *passed_on.borrow();
    (restored.expect("nothing suspends"), next, count)
}

fn survivor(registry: &Registry<Bench>) -> Rc<Generation<Bench>> {
    registry.get(ID).expect("the generation is restored")
}

#[test]
fn each_release_founds_a_log_with_its_own_format_and_fields() {
    let (old, newer) = (founded(Release::SixZero), founded(Release::SixTwo));
    let format = |rig: &Rig| rig.shelf.0.borrow()[FORMAT].clone();
    assert_eq!(format(&old), "FoundationDB/LogServer/2/4");
    assert_eq!(format(&newer), "FoundationDB/LogServer/3/0");
    let counts = [&old, &newer].map(|rig| {
        [
            stored(rig, b"version/"),
            stored(rig, b"ProtocolVersion/"),
            stored(rig, b"TLogSpillType/"),
        ]
    });
    assert_eq!(counts, [[1, 0, 0], [1, 1, 0]]);
}

#[test]
fn the_oldest_release_spills_values_and_frees_the_queue_behind_them() {
    let rig = founded(Release::SixZero);
    [10, 20, 30]
        .into_iter()
        .for_each(|version| write(&rig, version));
    let end = rig.era.entry(Version(20)).expect("the entry is kept").end;
    spill(&rig, 20);
    assert_eq!(stored(&rig, b"TagMsg/"), 2);
    assert_eq!(stored(&rig, b"TagMsgRef/"), 0);
    assert_eq!(stored(&rig, RECOVERY_LOCATION), 0);
    assert_eq!(*rig.tape.popped.borrow(), [end]);
    assert!(rig.era.entry(Version(10)).is_none());
}

#[test]
fn the_newer_release_spills_references_and_keeps_the_queue() {
    let rig = founded(Release::SixTwo);
    [10, 20, 30]
        .into_iter()
        .for_each(|version| write(&rig, version));
    spill(&rig, 20);
    assert_eq!(stored(&rig, b"TagMsg/"), 0);
    assert!(stored(&rig, b"TagMsgRef/") > 0);
    assert_eq!(stored(&rig, RECOVERY_LOCATION), 1);
    assert_eq!(*rig.tape.popped.borrow(), Vec::<Location>::new());
}

#[test]
fn both_releases_restore_what_they_spilled_and_what_they_queued() {
    [Release::SixZero, Release::SixTwo]
        .into_iter()
        .for_each(|release| {
            let rig = founded(release);
            [10, 20, 30]
                .into_iter()
                .for_each(|version| write(&rig, version));
            spill(&rig, 20);
            let (restored, next, _) = restore(release, &rig);
            assert_eq!(restored, Ok(()));
            let era = survivor(&next.era.shared.registry);
            assert_eq!(era.marks.durably_spilled.get(), Version(20));
            assert_eq!(era.version.get(), Version(30));
            assert!(era.holds_since(tag(), Version(21)));
        });
}

#[test]
fn the_oldest_release_skips_entries_it_already_spilled() {
    let rig = founded(Release::SixZero);
    write(&rig, 10);
    write(&rig, 20);
    rig.shelf.0.borrow_mut().insert(
        rig.era.keys().field(Field::Version),
        20_i64.to_le_bytes().to_vec().into(),
    );
    let (restored, next, _) = restore(Release::SixZero, &rig);
    assert_eq!(restored, Ok(()));
    let era = survivor(&next.era.shared.registry);
    assert_eq!(era.version.get(), Version(20));
    assert!(!era.holds_since(tag(), Version(1)));
}

#[test]
fn a_still_older_format_is_passed_on() {
    let rig = founded(Release::SixZero);
    rig.shelf
        .0
        .borrow_mut()
        .insert(FORMAT.into(), "FoundationDB/LogServer/2/3".into());
    let (restored, _, passed_on) = restore(Release::SixZero, &rig);
    assert_eq!(restored, Err(Fault::genuine(ErrorCode::WORKER_REMOVED)));
    assert_eq!(passed_on, 1);
}

#[test]
fn releases_recognize_only_their_own_formats() {
    let recognized = |records: Records| {
        [
            "FoundationDB/LogServer/2/2",
            "FoundationDB/LogServer/2/3",
            "FoundationDB/LogServer/2/4",
            "FoundationDB/LogServer/3/0",
            "FoundationDB/LogServer/3/1",
        ]
        .map(|format| records.recognize(format.as_bytes()))
    };
    assert_eq!(
        recognized(Records::Assumed(SpillType::Value)),
        [
            Recognition::Foreign,
            Recognition::Succeeded,
            Recognition::Readable,
            Recognition::Foreign,
            Recognition::Foreign,
        ]
    );
    assert_eq!(
        recognized(Records::Assumed(SpillType::Reference)),
        [
            Recognition::Foreign,
            Recognition::Foreign,
            Recognition::Foreign,
            Recognition::Readable,
            Recognition::Unexpected,
        ]
    );
}

#[test]
fn only_the_oldest_release_forgets_references_when_erasing() {
    let count = |edition: Edition<Bench>| {
        let rig = Rig::new(Setup::default());
        rig.era.keys().everything(edition.records).count()
    };
    assert_eq!(count(Release::SixZero.edition()), 8);
    assert_eq!(count(Release::SixTwo.edition()), 11);
    assert_eq!(Records::Described.methods().len(), 2);
    assert_eq!(
        Records::Assumed(SpillType::Value).methods(),
        [Method::ByValue]
    );
}

#[test]
fn only_the_current_server_names_the_tag_of_an_ended_stream() {
    let details = |ends: StreamEnds| {
        let ended = ends.describe(Event::info(c"TLogPeekStreamEnd"), Tag::CACHE);
        ended.details.len()
    };
    let old = [Release::SixZero, Release::SixTwo]
        .map(|release| details(release.edition::<Bench>().stream_ends));
    assert_eq!(old, [0, 0]);
    assert_eq!(details(Edition::<Bench>::default().stream_ends), 1);
}

#[test]
fn only_the_oldest_release_gives_up_a_queue_that_is_still_opening() {
    let removed = Fault::genuine(ErrorCode::WORKER_REMOVED);
    let given_up = [Release::SixZero, Release::SixTwo].map(|release| {
        let rig = Rig::new(setup(release));
        rig.tape.reel.set(Reel::Stuck);
        let replay = Replay {
            shared: rig.era.shared.clone(),
            recover_at: Location::START,
            abandoned: Promised::settled(Ok(())).boxed_local(),
        };
        replay.run().now_or_never()
    });
    assert_eq!(given_up, [Some(Err(removed)), None]);
}
