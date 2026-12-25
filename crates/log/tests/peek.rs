mod bench;

use std::rc::Rc;

use bench::{Letter, Mailbox, Passage, Rig, Setup, finish, frame, packet};
use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log::{
    entry::Entry,
    generation::SpillType,
    peek::{Patience, Peek, Reply, Request, Scope},
    pop::Pop,
    sessions::Handoff,
    shared::Versioning,
    spill::Spill,
    station::{Meter, Milestone},
    tag_log::Predecessor,
};
use crustacean_runtime::{fault::Fault, tasks::TaskId};
use futures::FutureExt;

const TAG: Tag = Tag {
    locality: Locality(0),
    id: 0,
};
const LATEST: i64 = 8;

fn open(setup: Setup) -> Rig {
    let rig = Rig::new(setup);
    rig.era.marks.locality.set(Locality(0));
    rig
}

fn write(rig: &Rig, version: i64, tag: Tag) {
    let era = &rig.era;
    let messages = packet(&[frame(&[tag], &[version as u8; 30])]);
    era.record(Version(version), &messages);
    era.enqueue(Version(version), messages.bytes().clone());
    era.reach(Milestone::Version, Version(version));
    era.reach(Milestone::QueueCommitted, Version(version));
}

fn spill(rig: &Rig, until: i64) {
    let spill = Spill {
        generation: rig.era.clone(),
        until: Version(until),
    };
    finish(spill.run());
}

fn pop(rig: &Rig, to: i64) {
    let pop = Pop {
        generation: rig.era.clone(),
        tag: TAG,
        to: Version(to),
    };
    finish(pop.request());
}

fn peek(rig: &Rig, begin: i64, patience: Patience) -> Rc<Mailbox> {
    let mailbox = Rc::new(Mailbox::default());
    let peek = Peek {
        generation: rig.era.clone(),
        request: Request {
            tag: TAG,
            asked: Handoff {
                begin: Version(begin),
                scope: Scope::Everything,
            },
            patience,
            turn: None,
        },
        caller: Box::new(Letter(mailbox.clone())),
    };
    TaskId::detach(
        peek.run()
            .map(|finished| finished.expect("the peek succeeds"))
            .boxed_local(),
    );
    mailbox
}

#[derive(Debug, PartialEq, Eq)]
struct Answer {
    end: Version,
    popped: Option<Version>,
    scope: Scope,
    messages: Vec<u8>,
}

impl From<Reply> for Answer {
    fn from(reply: Reply) -> Self {
        Self {
            end: reply.end,
            popped: reply.popped,
            scope: reply.scope,
            messages: reply.messages.slices().flatten().copied().collect(),
        }
    }
}

fn received(mailbox: &Mailbox) -> Option<Answer> {
    let reply = mailbox.0.borrow_mut().pop();
    reply.map(|reply| Answer::from(reply.expect("the peek is not refused")))
}

fn half_spilled(spill_type: SpillType) -> Rig {
    let rig = open(Setup {
        spill_type,
        reply_bytes: 1 << 20,
        ..Setup::default()
    });
    (1..=LATEST).for_each(|version| write(&rig, version, TAG));
    spill(&rig, LATEST / 2);
    rig
}

#[test]
fn a_pop_or_spill_during_a_spilled_peek_does_not_change_its_answer() {
    let disturbances: [fn(&Rig); 4] = [
        |rig| pop(rig, 3),
        |rig| spill(rig, LATEST),
        |rig| {
            pop(rig, LATEST - 1);
            spill(rig, LATEST);
        },
        |rig| {
            spill(rig, LATEST - 1);
            write(rig, LATEST + 1, TAG);
            pop(rig, LATEST + 1);
        },
    ];
    [SpillType::Value, SpillType::Reference]
        .into_iter()
        .flat_map(|spill_type| disturbances.map(|disturb| (spill_type, disturb)))
        .for_each(|(spill_type, disturb)| {
            let quiet = received(&peek(&half_spilled(spill_type), 2, Patience::Wait));
            let quiet = quiet.expect("nothing delays the peek");
            assert_eq!(quiet.end, Version(LATEST + 1));
            assert_eq!(quiet.messages.len(), 7 * (12 + 43));
            let rig = half_spilled(spill_type);
            rig.shelf.1.shut();
            let mailbox = peek(&rig, 2, Patience::Wait);
            disturb(&rig);
            assert_eq!(received(&mailbox), None);
            rig.shelf.1.open();
            assert_eq!(received(&mailbox), Some(quiet));
        });
}

#[test]
fn a_peek_below_the_popped_version_is_told_where_to_resume() {
    let rig = half_spilled(SpillType::Reference);
    pop(&rig, 6);
    let told = Answer {
        end: Version(6),
        popped: Some(Version(6)),
        scope: Scope::Everything,
        messages: Vec::new(),
    };
    assert_eq!(received(&peek(&rig, 2, Patience::Wait)), Some(told));
    let rest = received(&peek(&rig, 6, Patience::Wait)).expect("the peek is answered");
    assert_eq!((rest.end, rest.popped), (Version(LATEST + 1), None));
    assert_eq!(rest.messages.len(), 3 * (12 + 43));
}

#[test]
fn empty_peeks_are_held_back_until_messages_come_or_the_interval_ends() {
    let other = Tag { id: 1, ..TAG };
    let start = || {
        let rig = open(Setup {
            empty_peek_interval: 2.0,
            ..Setup::default()
        });
        write(&rig, 1, TAG);
        write(&rig, 2, other);
        let mailbox = peek(&rig, 2, Patience::Wait);
        write(&rig, 3, other);
        assert_eq!(received(&mailbox), None);
        (rig, mailbox)
    };
    let (rig, mailbox) = start();
    write(&rig, 4, TAG);
    let found = received(&mailbox).expect("a message ends the wait");
    assert_eq!((found.end, found.messages.len()), (Version(5), 12 + 43));
    let (rig, mailbox) = start();
    rig.era.host.advance(1.9);
    assert_eq!(received(&mailbox), None);
    rig.era.host.advance(2.0);
    let found = received(&mailbox).expect("the interval is over");
    assert_eq!((found.end, found.messages.len()), (Version(4), 0));
    let hasty = open(Setup::default());
    write(&hasty, 1, TAG);
    write(&hasty, 2, other);
    assert!(received(&peek(&hasty, 2, Patience::Wait)).is_some());
}

fn vectored(predecessor: Predecessor) -> Rig {
    let rig = open(Setup {
        versioning: Versioning::Vector,
        ..Setup::default()
    });
    write(&rig, 1, TAG);
    let log = rig.era.messages.tag(TAG).expect("the tag is known");
    log.predecessor.set(predecessor);
    write(&rig, 2, Tag { id: 1, ..TAG });
    rig
}

fn blocked(rig: &Rig) -> [usize; 2] {
    let meters = rig.desk.meters.borrow();
    [Meter::BlockingPeeks, Meter::BlockingPeekTimeouts]
        .map(|wanted| meters.iter().filter(|meter| **meter == wanted).count())
}

#[test]
fn version_vector_peeks_wait_for_their_own_tag() {
    let rig = vectored(Predecessor::Released);
    let mailbox = peek(&rig, 2, Patience::Wait);
    write(&rig, 3, Tag { id: 1, ..TAG });
    assert_eq!(received(&mailbox), None);
    write(&rig, 4, TAG);
    let found = received(&mailbox).expect("a message ends the wait");
    assert_eq!(found.messages.len(), 12 + 43);
    assert_eq!(blocked(&rig), [1, 0]);
    let held = received(&peek(&rig, 4, Patience::Wait));
    assert!(held.is_some_and(|found| found.messages.len() == 12 + 43));
    assert_eq!(blocked(&rig), [2, 0]);
}

#[test]
fn version_vector_peeks_wait_no_longer_than_the_timeout() {
    let rig = vectored(Predecessor::Released);
    let mailbox = peek(&rig, 2, Patience::Wait);
    rig.era.host.advance(0.9);
    assert_eq!(received(&mailbox), None);
    rig.era.host.advance(1.0);
    let found = received(&mailbox).expect("the timeout ends the wait");
    assert_eq!((found.end, found.messages.len()), (Version(3), 0));
    assert_eq!(blocked(&rig), [1, 1]);
}

#[test]
fn version_vector_peeks_do_not_wait_before_the_tag_outlives_its_predecessor() {
    let rig = vectored(Predecessor::Needed);
    assert!(received(&peek(&rig, 2, Patience::Wait)).is_some());
    let rig = vectored(Predecessor::Released);
    assert!(received(&peek(&rig, 2, Patience::Refuse)).is_some());
    spill(&rig, 2);
    assert!(received(&peek(&rig, 2, Patience::Wait)).is_some());
    assert_eq!(blocked(&rig), [0, 0]);
}

#[test]
fn a_peek_of_an_unreadable_entry_fails() {
    let failure = |at: usize, byte: u8| {
        let rig = half_spilled(SpillType::Reference);
        rig.tape.contents.borrow_mut()[at] = byte;
        let peek = Peek {
            generation: rig.era.clone(),
            request: Request {
                tag: TAG,
                asked: Handoff {
                    begin: Version(1),
                    scope: Scope::Everything,
                },
                patience: Patience::Wait,
                turn: None,
            },
            caller: Box::new(Letter(Rc::default())),
        };
        let failed = peek.run().now_or_never();
        (failed, rig.era.host.count(c"InvalidSerializationVersion"))
    };
    let newest = Entry::PREFIX_BYTES + size_of::<u64>() - 1;
    let incompatible = Fault::genuine(ErrorCode::INCOMPATIBLE_PROTOCOL_VERSION);
    assert_eq!(failure(newest, 0), (Some(Err(incompatible)), 1));
    assert_eq!(failure(0, 0xFF).0, Some(Err(Fault::INTERNAL)));
}

#[test]
fn the_station_hears_of_every_milestone() {
    let rig = half_spilled(SpillType::Value);
    let last = |wanted| {
        let passages = rig.desk.passages.borrow();
        let last = passages
            .iter()
            .rfind(|passage: &&Passage| passage.milestone == wanted);
        last.map(|passage| passage.version.0)
    };
    assert_eq!(last(Milestone::Version), Some(LATEST));
    assert_eq!(last(Milestone::QueueCommitted), Some(LATEST));
    assert_eq!(last(Milestone::Spilled), Some(LATEST / 2));
    assert_eq!(last(Milestone::DurablySpilled), Some(LATEST / 2));
}
