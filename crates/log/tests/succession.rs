mod bench;

use bench::{ID, Rig, Setup, finish};
use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log::{
    entry::Entry,
    generation::Inheritance,
    identity::LogId,
    pop::{Admission, Gatekeeper, Pop, Replay},
};

const TAG: Tag = Tag {
    locality: Locality(0),
    id: 0,
};
const HEIR: LogId = LogId([9, 9]);

fn inheritance() -> Inheritance {
    Inheritance {
        start: Version(41),
        recover_at: Version(60),
        tags: vec![TAG, TAG],
        older_generations: vec![Version(20), Version(30)],
    }
}

fn pop(rig: &Rig, to: i64) {
    let pop = Pop {
        generation: rig.era.clone(),
        tag: TAG,
        to: Version(to),
    };
    finish(pop.request());
}

fn popped(rig: &Rig) -> Option<Version> {
    rig.era.messages.tag(TAG).map(|log| log.popped.get())
}

#[test]
fn an_heir_starts_just_before_the_first_unrecovered_version() {
    let Rig { era, .. } = Rig::new(Setup::default());
    era.inherit(inheritance());
    let marks = &era.marks;
    assert_eq!(marks.unrecovered_before.get(), Version(41));
    assert_eq!(marks.recovered_at.get(), Version(60));
    [
        &marks.known_committed,
        &marks.spilled,
        &marks.durably_spilled,
    ]
    .into_iter()
    .for_each(|mark| assert_eq!(mark.get(), Version(40)));
    assert_eq!(era.version.get(), Version(40));
    assert_eq!(era.queue_committed.get(), Version(40));
    assert_eq!(era.recovery.remaining(), 2);
    assert_eq!(era.recovery.oldest_needed(), Some(Version(30)));
}

#[test]
fn an_heir_catches_up_with_one_empty_entry() {
    let rig = Rig::new(Setup::default());
    rig.era.inherit(inheritance());
    rig.era.catch_up(Version(60));
    let written = rig.tape.contents.borrow().clone();
    let entry = Entry::try_from(bytes::Bytes::from(written.clone())).expect("one whole entry");
    assert_eq!(entry.version, Version(60));
    assert_eq!(entry.known_committed, Version(40));
    assert_eq!((entry.id, entry.messages.len()), (ID, 0));
    assert_eq!(rig.era.version.get(), Version(60));
    rig.era.catch_up(Version(60));
    rig.era.catch_up(Version(50));
    assert_eq!(rig.era.version.get(), Version(60));
    rig.era.retire();
    rig.era.catch_up(Version(70));
    assert_eq!(rig.era.version.get(), Version(60));
    assert_eq!(*rig.tape.contents.borrow(), written);
}

#[test]
fn a_departing_log_ends_its_recovery_and_releases_the_storage_loop() {
    let rig = Rig::new(Setup::default());
    let shared = rig.era.shared.clone();
    let heir = rig.succeed(HEIR);
    [&rig.era, &heir].into_iter().for_each(|era| {
        shared.registry.enroll(era.clone());
        era.depart();
        let ended = era.recovery.complete.promised().outcome();
        let code = ended.and_then(Result::err).map(|fault| fault.code);
        assert_eq!(code, Some(ErrorCode::END_OF_STREAM));
        assert!(era.stopped.is_settled());
    });
    assert_eq!(shared.remove(&rig.era), 1);
    assert_eq!(rig.era.queue_committed.get(), Version::LAST);
    assert_eq!(shared.remove(&heir), 0);
    assert_eq!(heir.queue_committed.get(), Version(0));
}

#[test]
fn a_departing_log_that_committed_keeps_its_position() {
    let rig = Rig::new(Setup::default());
    let shared = rig.era.shared.clone();
    [&rig.era, &rig.succeed(HEIR)]
        .into_iter()
        .for_each(|era| shared.registry.enroll(era.clone()));
    rig.era.marks.queue_committing.set(Version(5));
    assert_eq!(shared.remove(&rig.era), 1);
    assert_eq!(rig.era.queue_committed.get(), Version(0));
}

#[test]
fn only_the_snapshot_that_closed_the_gate_opens_it() {
    let rig = Rig::new(Setup::default());
    let gate = Gatekeeper(&rig.era);
    let named = |name: &str| name.to_owned();
    assert_eq!(gate.open(named("first")), Admission::Refused);
    assert_eq!(gate.close(named("first")), Admission::Granted);
    assert_eq!(gate.close(named("second")), Admission::Refused);
    assert_eq!(gate.open(named("second")), Admission::Refused);
    pop(&rig, 12);
    assert_eq!(popped(&rig), None);
    assert_eq!(gate.open(named("first")), Admission::Granted);
    finish(Replay(rig.era.clone()).run());
    assert_eq!(popped(&rig), Some(Version(12)));
    assert_eq!(gate.close(named("second")), Admission::Granted);
}

#[test]
fn a_forgotten_gate_opens_by_itself() {
    let rig = Rig::new(Setup::default());
    let pause = rig.era.shared.tuning.longest_pop_pause;
    rig.era.host.advance(100.0);
    Gatekeeper(&rig.era).close("lost".to_owned());
    pop(&rig, 12);
    rig.era.host.advance(99.0 + pause);
    assert_eq!(popped(&rig), None);
    rig.era.host.advance(101.0 + pause);
    assert_eq!(popped(&rig), Some(Version(12)));
}
