mod bench;

use std::rc::Rc;

use bench::{ID, Rig, Setup, finish};
use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log::{
    entry::Entry,
    founding::{Founding, Notes},
    generation::Generation,
    identity::LogId,
    keys::{ENCRYPTION_MODE, FORMAT, Field, RECOVERY_LOCATION},
    queue::Queue,
    replay::Replay,
    restoration::{Heir, Remnant, Restoration},
    station::Milestone,
    storage::Storage,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Operation, Setting},
    promise::Promised,
};
use crustacean_storage::location::Location;
use futures::FutureExt;

const INCOMPATIBLE: Fault = Fault::genuine(ErrorCode::INCOMPATIBLE_PROTOCOL_VERSION);
const UNREADABLE: Fault = Fault::genuine(ErrorCode::WORKER_RECOVERY_FAILED);
const VALID: u8 = 1;

struct Successor(Rc<Rig>);

impl Heir for Successor {
    fn adopt_encryption(&self, mode: &[u8]) {
        assert_eq!(mode, b"1");
    }

    fn quit_simulation(&self) {}

    fn pass_on(&self) -> Operation<()> {
        unreachable!("no earlier server reads this format")
    }

    fn revive(&self, remnant: &Remnant) {
        let era = self.0.succeed(remnant.id);
        era.shared.registry.enroll(era.clone());
    }

    fn rejoin(&self, _id: LogId) {}

    fn abandoned(&self) -> Operation<()> {
        Promised::never().boxed_local()
    }

    fn resume(&self, _id: LogId) {}

    fn register(&self) {}
}

fn founded(setting: Setting) -> Rc<Rig> {
    let rig = Rig::new(Setup {
        setting,
        tags: vec![Tag {
            locality: Locality(0),
            id: 0,
        }],
        ..Setup::default()
    });
    finish(Notes(rig.era.shared.clone()).found());
    finish(Founding(rig.era.clone()).run());
    Rc::new(rig)
}

fn restored(rig: &Rc<Rig>) -> Result<(), Fault> {
    let restoration = Restoration {
        shared: rig.era.shared.clone(),
        heir: Box::new(Successor(rig.clone())),
    };
    let finished = restoration.run().now_or_never();
    rig.era.shared.terminated.set(true);
    rig.era.shared.registry.clear();
    finished.expect("nothing suspends on the bench")
}

fn damaged(damage: impl FnOnce(&Rig, &dyn Fn(Field) -> Bytes)) -> Result<(), Fault> {
    let rig = founded(Setting::Simulated);
    damage(&rig, &|field| rig.era.keys().field(field));
    restored(&rig)
}

#[test]
fn an_undamaged_store_is_restored() {
    assert_eq!(damaged(|_, _| {}), Ok(()));
}

#[test]
fn a_foreign_store_is_refused_before_its_rows_are_read() {
    [Setting::Simulated, Setting::Real]
        .into_iter()
        .for_each(|setting| {
            let rig = founded(setting);
            rig.shelf.set(FORMAT, b"FoundationDB/LogServer/4/0");
            rig.shelf.set(ENCRYPTION_MODE, b"1");
            rig.shelf.set(RECOVERY_LOCATION, b"?");
            Field::ALL.iter().for_each(|field| {
                rig.shelf.set(&rig.era.keys().field(*field), b"?");
            });
            assert_eq!(restored(&rig), Err(UNREADABLE));
            assert_eq!(rig.era.host.count(c"UnsupportedDBFormat"), 1);
        });
}

#[test]
fn damaged_rows_end_the_restoration_with_an_error() {
    let internal = Err(Fault::INTERNAL);
    [0, 3, u32::MAX].into_iter().for_each(|unknown| {
        let found = damaged(|rig, key| {
            rig.shelf
                .set(&key(Field::SpillType), &unknown.to_le_bytes())
        });
        assert_eq!(found, internal);
    });
    Field::ALL
        .into_iter()
        .filter(|field| *field != Field::Locality)
        .for_each(|field| {
            assert_eq!(
                damaged(|rig, key| rig.shelf.set(&key(field), b"?")),
                internal
            );
        });
    assert_eq!(
        damaged(|rig, key| rig.shelf.set(&key(Field::Locality), b"")),
        internal
    );
    assert_eq!(
        damaged(|rig, _| rig.shelf.set(RECOVERY_LOCATION, &[0; 15])),
        internal
    );
    assert_eq!(
        damaged(|rig, key| rig.shelf.set(&key(Field::Version), &(-2i64).to_le_bytes())),
        internal
    );
    let another = |rig: &Rig| rig.succeed(LogId([1, 1])).keys();
    assert_eq!(
        damaged(|rig, _| {
            let key = another(rig).field(Field::RecoveryCount);
            rig.shelf.set(&key, &[0; 8]);
        }),
        internal
    );
    assert_eq!(
        damaged(|rig, _| {
            let popped = rig.era.keys().popped(Tag {
                locality: Locality(0),
                id: 0,
            });
            rig.shelf.set(&popped, b"?");
        }),
        internal
    );
}

#[test]
fn two_rows_for_one_popped_tag_end_the_restoration_with_an_error() {
    let found = damaged(|rig, _| {
        let tag = Tag {
            locality: Locality(0),
            id: 0,
        };
        let longer = [&rig.era.keys().popped(tag)[..], &tag.encoded()].concat();
        rig.shelf.set(&longer, &[0; 8]);
    });
    assert_eq!(found, Err(Fault::INTERNAL));
}

fn replayed(rig: &Rig) -> Result<(), Fault> {
    let replay = Replay {
        shared: rig.era.shared.clone(),
        recover_at: Location::START,
        abandoned: Promised::never().boxed_local(),
    };
    let finished = replay.run().now_or_never();
    finished.expect("nothing suspends on the bench")
}

fn entry(version: i64) -> Entry {
    Entry {
        version: Version(version),
        messages: Bytes::new(),
        known_committed: Version(0),
        id: ID,
    }
}

fn enrolled(setting: Setting) -> (Rig, Rc<Generation<bench::Bench>>) {
    let rig = Rig::new(Setup {
        setting,
        ..Setup::default()
    });
    let era = rig.era.clone();
    era.shared.registry.enroll(era.clone());
    (rig, era)
}

#[test]
fn entries_of_an_unknown_protocol_end_the_replay() {
    let replay = |protocol: u64| {
        let (rig, era) = enrolled(Setting::Real);
        entry(4).append_to(rig.tape.as_ref());
        rig.tape.contents.borrow_mut()[Entry::PREFIX_BYTES..][..size_of::<u64>()]
            .copy_from_slice(&protocol.to_le_bytes());
        let finished = replayed(&rig);
        era.shared.registry.clear();
        let reports = [c"InvalidSerializationVersion", c"FutureProtocolVersion"]
            .map(|kind| era.host.count(kind));
        (finished, era.version.get().0, reports)
    };
    let refused = Err(INCOMPATIBLE);
    assert_eq!(replay(0), (refused, 0, [1, 0]));
    assert_eq!(replay(0x0FDB_00A2_0006_0000), (refused, 0, [1, 0]));
    assert_eq!(replay(0x0FDB_00A2_0006_0001), (Ok(()), 4, [0, 0]));
    assert_eq!(replay(0x0FDB_00B0_7300_0000), (Ok(()), 4, [0, 0]));
    assert_eq!(replay(0x1FDB_00B0_74FF_FFFF), (Ok(()), 4, [0, 0]));
    assert_eq!(replay(0x0FDB_00B0_7500_0000), (refused, 0, [0, 1]));
    assert_eq!(replay(u64::MAX), (refused, 0, [0, 1]));
}

#[test]
fn an_entry_of_an_impossible_size_ends_the_replay() {
    let replay = |size: u32| {
        let (rig, era) = enrolled(Setting::Real);
        rig.tape.append(&size.to_le_bytes());
        rig.tape.append(&[0; 8]);
        let finished = replayed(&rig);
        era.shared.registry.clear();
        (finished, rig.tape.contents.borrow().len())
    };
    assert_eq!(replay(100 << 20), (Err(Fault::INTERNAL), 12));
    assert_eq!(replay(u32::MAX), (Err(Fault::INTERNAL), 12));
    let largest = (100 << 20) - 1;
    assert_eq!(replay(largest), (Ok(()), largest as usize + 5));
}

#[test]
fn a_damaged_entry_ends_the_replay() {
    let whole = Rig::new(Setup::default()).tape;
    let length = entry(4).append_to(whole.as_ref()).end.0 as usize;
    let replay = |at: usize, byte: u8| {
        let (rig, era) = enrolled(Setting::Real);
        entry(4).append_to(rig.tape.as_ref());
        rig.tape.contents.borrow_mut()[at] = byte;
        let finished = replayed(&rig);
        era.shared.registry.clear();
        finished
    };
    let message_length = Entry::PREFIX_BYTES + 2 * size_of::<u64>();
    assert_eq!(replay(message_length, 0xFF), Err(Fault::INTERNAL));
    assert_eq!(replay(length - 1, 2), Err(Fault::INTERNAL));
    assert_eq!(replay(length - 1, VALID), Ok(()));
}

#[test]
fn an_older_entry_is_only_tolerated_outside_simulation() {
    let replay = |setting| {
        let (rig, era) = enrolled(setting);
        era.reach(Milestone::Version, Version(5));
        entry(4).append_to(rig.tape.as_ref());
        entry(6).append_to(rig.tape.as_ref());
        let finished = replayed(&rig);
        era.shared.registry.clear();
        (finished, era.version.get())
    };
    assert_eq!(replay(Setting::Real), (Ok(()), Version(6)));
    assert_eq!(
        replay(Setting::Simulated),
        (Err(Fault::INTERNAL), Version(5))
    );
}
