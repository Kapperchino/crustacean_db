mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bench::Bench;
use crustacean_cluster_controller::{
    incumbents::Stage,
    office::Reply,
    recovery::{Heritage, Predecessor, Realm, Recovery, Rehearsal},
    refusal::Refusal,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Operation, Setting},
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Deed {
    Enter(Stage),
    Lock,
    Follow,
    StartClock,
    Announce,
    Settle,
    Commit,
    Rehearse,
    Acknowledge,
    TrackLogs,
    Durable,
    Serve,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Event {
    Overtaken,
    Rebuilt,
    EpochEnded,
}

#[derive(Clone)]
struct Kingdom {
    host: Bench,
    predecessors: Rc<RefCell<VecDeque<Predecessor>>>,
    events: Rc<RefCell<VecDeque<Event>>>,
    current: Rc<Cell<Option<Event>>>,
    answer: Reply,
    rehearsal: Rehearsal,
    deeds: Rc<RefCell<Vec<Deed>>>,
}

impl Kingdom {
    fn facing(events: &[(Predecessor, Event)], answer: Reply) -> Self {
        Self {
            host: Bench::seeded(3, Setting::Simulated),
            predecessors: Rc::new(RefCell::new(events.iter().map(|(seen, _)| *seen).collect())),
            events: Rc::new(RefCell::new(
                events.iter().map(|(_, event)| *event).collect(),
            )),
            current: Rc::default(),
            answer,
            rehearsal: Rehearsal::Underway,
            deeds: Rc::default(),
        }
    }

    fn note(&self, deed: Deed) {
        self.deeds.borrow_mut().push(deed);
    }

    fn when(&self, event: Event) -> Operation<()> {
        match self.current.get() == Some(event) {
            true => ready(Ok(())).boxed_local(),
            false => pending().boxed_local(),
        }
    }

    fn recover(&self) -> Option<Result<(), Fault>> {
        let realm = self.clone();
        Recovery { realm }.run().now_or_never()
    }

    fn deeds(&self) -> Vec<Deed> {
        self.deeds.borrow().clone()
    }
}

fn done() -> Operation<()> {
    ready(Ok(())).boxed_local()
}

impl Realm for Kingdom {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn enter(&self, stage: Stage) -> Result<(), Fault> {
        self.note(Deed::Enter(stage));
        Ok(())
    }

    fn read_state(&self) -> Operation<()> {
        done()
    }

    fn inherit(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn settle_backlog(&self) -> Operation<()> {
        done()
    }

    fn lock_state(&self) -> Operation<()> {
        self.note(Deed::Lock);
        done()
    }

    fn predecessor(&self) -> Predecessor {
        self.current.set(self.events.borrow_mut().pop_front());
        let next = self.predecessors.borrow_mut().pop_front();
        next.expect("each attempt was foreseen")
    }

    fn predecessor_change(&self) -> Operation<()> {
        self.when(Event::Overtaken)
    }

    fn follow_predecessor(&self) -> Result<(), Fault> {
        self.note(Deed::Follow);
        Ok(())
    }

    fn start_minimum_duration(&self) -> Result<(), Fault> {
        self.note(Deed::StartClock);
        Ok(())
    }

    fn announce(&self) -> Result<(), Fault> {
        self.note(Deed::Announce);
        Ok(())
    }

    fn rebuild(&self) -> Operation<()> {
        self.when(Event::Rebuilt)
    }

    fn announcement(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn epoch_end(&self) -> Operation<()> {
        self.when(Event::EpochEnded)
    }

    fn settle(&self) -> Result<Heritage, Fault> {
        self.note(Deed::Settle);
        Ok(Heritage::Inherited)
    }

    fn commit(&self) -> Result<(), Fault> {
        self.note(Deed::Commit);
        Ok(())
    }

    fn rehearse(&self) -> Operation<()> {
        self.note(Deed::Rehearse);
        done()
    }

    fn rehearsal(&self) -> Rehearsal {
        self.rehearsal
    }

    fn acknowledge(&self) -> Rehearsal {
        self.note(Deed::Acknowledge);
        Rehearsal::Over
    }

    fn confirmation(&self) -> Operation<Reply> {
        ready(Ok(self.answer)).boxed_local()
    }

    fn track_logs(&self) -> Result<(), Fault> {
        self.note(Deed::TrackLogs);
        Ok(())
    }

    fn durable(&self) -> Operation<()> {
        self.note(Deed::Durable);
        done()
    }

    fn serve(&self, _duration: f64) -> Result<(), Fault> {
        self.note(Deed::Serve);
        Ok(())
    }
}

#[test]
fn each_stage_follows_the_work_that_justifies_it() {
    let kingdom = Kingdom::facing(&[(Predecessor::Known, Event::Rebuilt)], Reply::Accepted);
    assert_eq!(kingdom.recover(), None);
    let expected = [
        Deed::Enter(Stage::ReadingState),
        Deed::Enter(Stage::LockingState),
        Deed::Lock,
        Deed::Enter(Stage::Recruiting),
        Deed::Follow,
        Deed::StartClock,
        Deed::Announce,
        Deed::Settle,
        Deed::Enter(Stage::RecoveryTransaction),
        Deed::Commit,
        Deed::Rehearse,
        Deed::Acknowledge,
        Deed::Enter(Stage::WritingState),
        Deed::TrackLogs,
        Deed::Durable,
        Deed::Enter(Stage::AcceptingCommits),
        Deed::Serve,
    ];
    assert_eq!(kingdom.deeds(), expected);
}

#[test]
fn a_new_view_of_the_old_logs_restarts_recruitment_but_not_the_clock() {
    let kingdom = Kingdom::facing(
        &[
            (Predecessor::Unknown, Event::Overtaken),
            (Predecessor::Known, Event::Overtaken),
            (Predecessor::Known, Event::Rebuilt),
        ],
        Reply::Accepted,
    );
    assert_eq!(kingdom.recover(), None);
    let deeds = kingdom.deeds();
    let count = |deed| deeds.iter().filter(|done| **done == deed).count();
    let counts = [Deed::Announce, Deed::Follow, Deed::StartClock, Deed::Settle].map(count);
    assert_eq!(counts, [3, 2, 1, 1]);
}

#[test]
fn recruitment_must_outlive_neither_the_epoch_end_nor_a_refused_commit() {
    let ended = Kingdom::facing(&[(Predecessor::Known, Event::EpochEnded)], Reply::Accepted);
    assert_eq!(ended.recover(), Some(Err(Refusal::Contradiction.into())));
    assert!(!ended.deeds().contains(&Deed::Commit));
    let refused = Kingdom::facing(&[(Predecessor::Known, Event::Rebuilt)], Reply::Declined);
    assert_eq!(refused.recover(), Some(Err(Refusal::RecoveryFailed.into())));
    assert!(!refused.deeds().contains(&Deed::TrackLogs));
}

#[test]
fn a_commit_that_ends_before_its_acknowledgement_fails_the_recovery() {
    let events = [(Predecessor::Known, Event::Rebuilt)];
    let hasty = Kingdom {
        rehearsal: Rehearsal::Over,
        ..Kingdom::facing(&events, Reply::Accepted)
    };
    assert_eq!(hasty.recover(), Some(Err(Refusal::Contradiction.into())));
    assert!(!hasty.deeds().contains(&Deed::Acknowledge));
}
