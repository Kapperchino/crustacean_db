#[path = "../../log/tests/bench/mod.rs"]
mod bench;

use std::rc::Rc;

use bench::{Bench, Rig, Setup, finish};
use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log::{
    generation::{Generation, Inheritance},
    identity::LogId,
    pop::Admission,
    station::Redirection,
};
use crustacean_old_log::pop::Pops;
use futures::FutureExt;

type Era = Rc<Generation<Bench>>;

const PAUSE: f64 = 300.0;

fn tag(id: u16) -> Tag {
    Tag {
        locality: Locality(0),
        id,
    }
}

fn rig(tags: &[Tag]) -> Rig {
    let rig = Rig::new(Setup {
        tags: tags.to_vec(),
        ..Setup::default()
    });
    rig.era.marks.locality.set(Locality(0));
    rig
}

fn pop(era: &Era, tag: Tag, to: i64) {
    finish(Pops(era.clone()).request(tag, Version(to)));
}

fn popped(era: &Era, tag: Tag) -> Option<Version> {
    era.messages.tag(tag).map(|log| log.popped.get())
}

fn close(era: &Era) -> Admission {
    Pops(era.clone()).close("snapshot".to_owned())
}

fn open(era: &Era, owner: &str) -> Admission {
    Pops(era.clone())
        .open(owner.to_owned())
        .now_or_never()
        .expect("nothing suspends on the bench")
        .expect("the pops succeed")
}

#[test]
fn ignored_pops_wait_until_the_owner_opens_the_gate() {
    let era = rig(&[]).era;
    assert_eq!(close(&era), Admission::Granted);
    assert_eq!(close(&era), Admission::Refused);
    [8, 12, 3].into_iter().for_each(|to| pop(&era, tag(0), to));
    assert_eq!(popped(&era, tag(0)), None);
    assert_eq!(open(&era, "stranger"), Admission::Refused);
    assert_eq!(popped(&era, tag(0)), None);
    assert_eq!(open(&era, "snapshot"), Admission::Granted);
    assert_eq!(popped(&era, tag(0)), Some(Version(12)));
    assert!(era.postponed_pops.borrow().is_empty());
    assert_eq!(era.host.count(c"PlayIgnoredPop"), 1);
}

#[test]
fn an_open_gate_cannot_be_opened_again() {
    let era = rig(&[]).era;
    assert_eq!(open(&era, "snapshot"), Admission::Refused);
    assert_eq!(close(&era), Admission::Granted);
    assert_eq!(open(&era, "snapshot"), Admission::Granted);
    assert_eq!(open(&era, "snapshot"), Admission::Refused);
}

#[test]
fn the_next_pop_after_the_deadline_replays_the_ignored_ones_first() {
    let era = rig(&[]).era;
    close(&era);
    pop(&era, tag(0), 8);
    era.host.advance(PAUSE);
    pop(&era, tag(1), 4);
    assert_eq!((popped(&era, tag(0)), popped(&era, tag(1))), (None, None));
    era.host.advance(PAUSE + 1.0);
    assert_eq!(popped(&era, tag(0)), None);
    pop(&era, tag(1), 5);
    assert_eq!(popped(&era, tag(0)), Some(Version(8)));
    assert_eq!(popped(&era, tag(1)), Some(Version(5)));
    assert_eq!(era.host.count(c"ResetIgnorePopRequest"), 1);
    assert_eq!(close(&era), Admission::Granted);
}

#[test]
fn opening_the_gate_replays_only_the_pops_of_the_generation_asked() {
    let rig = rig(&[]);
    let (era, other) = (rig.era.clone(), rig.succeed(LogId([8, 8])));
    close(&era);
    pop(&era, tag(0), 8);
    pop(&other, tag(0), 9);
    assert_eq!(open(&era, "snapshot"), Admission::Granted);
    assert_eq!(popped(&era, tag(0)), Some(Version(8)));
    assert_eq!(popped(&other, tag(0)), None);
    pop(&other, tag(0), 5);
    assert_eq!(popped(&other, tag(0)), Some(Version(5)));
}

#[test]
fn recovery_completes_silently_with_the_last_needed_pop() {
    let era = rig(&[tag(0), tag(1)]).era;
    era.inherit(Inheritance {
        start: Version(5),
        recover_at: Version(10),
        tags: vec![tag(0), tag(1)],
        older_generations: Vec::new(),
    });
    era.start_tags();
    era.marks.durable_known_committed.set(Version(10));
    pop(&era, tag(0), 10);
    assert_eq!(era.recovery.remaining(), 2);
    pop(&era, tag(0), 11);
    assert!(!era.recovery.complete.is_settled());
    pop(&era, tag(1), 11);
    assert!(era.recovery.complete.is_settled());
    assert_eq!(era.host.count(c"TLogPoppedTag"), 2);
    assert_eq!(era.host.count(c"TLogRecoveryComplete"), 0);
}

#[test]
fn a_pseudo_tag_pops_the_router_tag_it_maps_to() {
    let rig = rig(&[]);
    let pseudo = Tag {
        locality: Locality::LOG_ROUTER_MAPPED,
        id: 3,
    };
    let router = Tag {
        locality: Locality::LOG_ROUTER,
        id: 3,
    };
    pop(&rig.era, pseudo, 7);
    assert_eq!(popped(&rig.era, router), None);
    assert_eq!(rig.era.host.count(c"TLogPopNoLogSystem"), 1);
    rig.desk.redirection.set(Some(Redirection::To(Version(6))));
    pop(&rig.era, pseudo, 7);
    assert_eq!(popped(&rig.era, router), Some(Version(6)));
    rig.desk.redirection.set(Some(Redirection::Unmapped));
    let refused = Pops(rig.era.clone())
        .request(pseudo, Version(9))
        .now_or_never()
        .expect("nothing suspends on the bench");
    assert_eq!(
        refused.map_err(|fault| fault.code),
        Err(ErrorCode::INTERNAL_ERROR)
    );
}
