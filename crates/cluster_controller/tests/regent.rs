use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use bytes::Bytes;
use crustacean_cluster_controller::{
    coercion::{Province, Rearrangement},
    regent::{Audience, LAST_EPOCH_END, Petition, Reading, Subject, Throne, Whereabouts, reign},
};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{
    FutureExt,
    future::{pending, ready},
};

const END: Version = Version(70);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Deed {
    Answered(Audience),
    Considered(usize),
    Declared,
    Ignored(Whereabouts),
}

#[derive(Default)]
struct Court {
    readings: RefCell<VecDeque<Reading>>,
    petitions: RefCell<VecDeque<Option<Petition>>>,
    waiting: RefCell<VecDeque<Whereabouts>>,
    configuring: Option<usize>,
    deeds: RefCell<Vec<Deed>>,
}

#[derive(Clone)]
struct Seat {
    court: Rc<Court>,
    failure: Option<Fault>,
}

fn arrival<T: 'static>(next: Option<T>) -> Operation<T> {
    next.map_or_else(
        || pending().boxed_local(),
        |next| ready(Ok(next)).boxed_local(),
    )
}

impl Throne for Seat {
    fn activation(&self) -> Operation<()> {
        arrival(Some(()))
    }

    fn ascend(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn version_request(&self) -> Operation<Reading> {
        arrival(self.court.readings.borrow_mut().pop_front())
    }

    fn epoch_end(&self) -> Version {
        END
    }

    fn answer_version(&self, audience: Audience) {
        self.note(Deed::Answered(audience));
    }

    fn commit_request(&self) -> Operation<()> {
        let waiting = !self.court.petitions.borrow().is_empty();
        arrival(waiting.then_some(()))
    }

    fn petition(&self) -> Option<Petition> {
        let next = self.court.petitions.borrow_mut().pop_front();
        next.expect("a commit was asked for")
    }

    fn subject(&self, mutation: usize) -> Subject {
        self.note(Deed::Considered(mutation));
        match self.court.configuring == Some(mutation) {
            true => Subject::Configuration,
            false => Subject::Other,
        }
    }

    fn declare(&self) {
        self.note(Deed::Declared);
    }

    fn location_request(&self, whereabouts: Whereabouts) -> Operation<()> {
        let mut waiting = self.court.waiting.borrow_mut();
        let next = waiting.front() == Some(&whereabouts);
        arrival(next.then(|| waiting.pop_front()).map(drop))
    }

    fn ignore_location(&self, whereabouts: Whereabouts) {
        self.note(Deed::Ignored(whereabouts));
    }

    fn failure(&self) -> Operation<()> {
        self.failure.map_or_else(
            || pending().boxed_local(),
            |fault| ready(Err(fault)).boxed_local(),
        )
    }
}

impl Seat {
    fn at(court: Court) -> Self {
        Self {
            court: Rc::new(court),
            failure: None,
        }
    }

    fn note(&self, deed: Deed) {
        self.court.deeds.borrow_mut().push(deed);
    }
}

fn petition(snapshot: Version, reads: &[KeyRange]) -> Option<Petition> {
    Petition::new(3, snapshot, END, reads)
}

#[test]
fn a_reign_ends_with_the_first_transaction_that_changes_the_configuration() {
    let seat = Seat::at(Court {
        readings: RefCell::new([Reading::Strict, Reading::Tentative].into()),
        petitions: RefCell::new([petition(Version(69), &[]), petition(END, &[])].into()),
        waiting: RefCell::new([Whereabouts::Granules].into()),
        configuring: Some(1),
        ..Court::default()
    });
    assert_eq!(reign(seat.clone()).now_or_never(), Some(Ok(())));
    assert_eq!(
        *seat.court.deeds.borrow(),
        [
            Deed::Answered(Audience::Withheld),
            Deed::Answered(Audience::Granted),
            Deed::Considered(0),
            Deed::Considered(1),
            Deed::Declared,
        ]
    );
}

#[test]
fn a_transaction_that_leaves_the_configuration_alone_is_dropped() {
    let seat = Seat::at(Court {
        petitions: RefCell::new([petition(END, &[])].into()),
        waiting: RefCell::new([Whereabouts::Shards, Whereabouts::Shards].into()),
        ..Court::default()
    });
    assert_eq!(reign(seat.clone()).now_or_never(), None);
    let deeds = seat.court.deeds.borrow();
    assert!(!deeds.contains(&Deed::Declared));
    assert_eq!(deeds.last(), Some(&Deed::Ignored(Whereabouts::Shards)));
}

#[test]
fn an_emergency_reads_at_the_end_of_the_epoch_and_not_the_end_itself() {
    let end = KeyRange::single(Bytes::from_static(LAST_EPOCH_END));
    let other = KeyRange::single(Bytes::from_static(b"\xff/conf/usable_regions"));
    assert!(petition(END, std::slice::from_ref(&other)).is_some());
    assert_eq!(petition(END, &[other, end]), None);
    assert_eq!(petition(Version(71), &[]), None);
}

#[test]
fn versions_are_given_only_to_tentative_readers_of_a_past_epoch() {
    let audiences = [
        (Reading::Tentative, END),
        (Reading::Tentative, Version(0)),
        (Reading::Strict, END),
    ]
    .map(|(reading, end)| Audience::new(reading, end));
    assert_eq!(
        audiences,
        [Audience::Granted, Audience::Withheld, Audience::Withheld]
    );
}

#[test]
fn a_failed_proxy_displaces_the_provisional_master() {
    let seat = Seat {
        failure: Some(Fault::IO),
        ..Seat::at(Court::default())
    };
    assert_eq!(reign(seat).now_or_never(), Some(Err(Fault::IO)));
}

fn provinces(priorities: [i32; 3]) -> Vec<Province> {
    ["home", "far", "away"]
        .into_iter()
        .zip(priorities)
        .map(|(name, priority)| Province {
            data_center: Bytes::from_static(name.as_bytes()),
            priority,
        })
        .collect()
}

#[test]
fn a_forced_recovery_prefers_its_own_region() {
    let home = Bytes::from_static(b"home");
    let around = |priorities| Rearrangement::around(&home, &provinces(priorities));
    assert_eq!(around([2, -1, -3]), Rearrangement::Unneeded);
    assert_eq!(
        around([-1, 2, -3]),
        Rearrangement::Priorities(vec![1, -1, -3])
    );
    assert_eq!(
        around([0, 0, -1]),
        Rearrangement::Priorities(vec![0, -1, -1])
    );
}
