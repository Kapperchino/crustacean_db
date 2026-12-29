use std::{cell::RefCell, rc::Rc};

use crustacean_cluster_controller::{
    enrolment::{
        Allegiance, Application, Belonging, ClusterId, DatabaseInfo, EnrolmentDesk, Greeting,
        Purpose, enrol,
    },
    registration::{Arrival, Generation, Record, Residence},
    singletons::Office,
    worker::WorkerId,
};
use crustacean_runtime::host::Operation;
use futures::{FutureExt, future::ready};

const OURS: Allegiance = Allegiance {
    worker: Some(ClusterId([1, 1])),
    cluster: Some(ClusterId([1, 1])),
    purpose: Purpose::Service,
};
const FOREIGN: Allegiance = Allegiance {
    worker: Some(ClusterId([2, 2])),
    ..OURS
};

#[test]
fn only_a_serving_worker_of_another_cluster_is_foreign() {
    let tester = Allegiance {
        purpose: Purpose::Testing,
        ..FOREIGN
    };
    let undecided = Allegiance {
        cluster: None,
        ..FOREIGN
    };
    assert_eq!(FOREIGN.belonging(), Belonging::Foreign);
    [OURS, tester, undecided]
        .iter()
        .for_each(|allegiance| assert_eq!(allegiance.belonging(), Belonging::Ours));
}

struct Desk {
    journal: Rc<RefCell<Vec<String>>>,
    allegiance: Allegiance,
    known: Option<Record>,
    database_info: DatabaseInfo,
    arrivals: Vec<(Office, Arrival)>,
}

impl Desk {
    fn note(&self, note: impl Into<String>) {
        self.journal.borrow_mut().push(note.into());
    }
}

macro_rules! steps {
    ($($name:ident)*) => { $(fn $name(&self) { self.note(stringify!($name)); })* };
}

macro_rules! dealings {
    ($($name:ident)*) => { $(fn $name(&self, office: Office) {
        self.note(format!(concat!(stringify!($name), " {:?}"), office));
    })* };
}

const NEWCOMER: Record = Record {
    worker: WorkerId([7, 7]),
    generation: Generation(3),
};

impl EnrolmentDesk for Desk {
    fn find_coordinators(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn allegiance(&self) -> Allegiance {
        self.allegiance
    }
    fn application(&self) -> Application {
        Application {
            record: NEWCOMER,
            known: self.known,
        }
    }
    fn greet(&self, greeting: Greeting) {
        self.note(format!("greet {greeting:?}"));
    }
    fn database_info(&self) -> DatabaseInfo {
        self.database_info
    }
    fn arrival(&self, office: Office) -> Option<Arrival> {
        let mut arrivals = self.arrivals.iter();
        arrivals
            .find(|(other, _)| *other == office)
            .map(|(_, arrival)| *arrival)
    }
    fn note_incompatible_peers(&self) {}
    fn tell_appraisal(&self) {}
    steps! {
        refuse await_better_recruits appraise note_exclusion enter renew replace_interface
        follow_knobs publish_database_info review_requests
    }
    dealings! { turn_away announce dismiss_incumbent seat }
}

fn enrolled(known: Option<Record>, database_info: DatabaseInfo) -> Vec<String> {
    dealt_with(OURS, known, database_info, Vec::new())
}

fn dealt_with(
    allegiance: Allegiance,
    known: Option<Record>,
    database_info: DatabaseInfo,
    arrivals: Vec<(Office, Arrival)>,
) -> Vec<String> {
    let journal = Rc::new(RefCell::new(Vec::new()));
    let desk = Desk {
        journal: journal.clone(),
        allegiance,
        known,
        database_info,
        arrivals,
    };
    assert_eq!(enrol(desk).now_or_never(), Some(Ok(())));
    journal.take()
}

#[test]
fn a_foreign_worker_is_only_refused() {
    assert_eq!(
        dealt_with(FOREIGN, None, DatabaseInfo::Held, Vec::new()),
        ["refuse"]
    );
}

#[test]
fn a_worker_is_entered_once_and_renewed_later() {
    assert_eq!(
        enrolled(None, DatabaseInfo::Held),
        [
            "greet Welcome",
            "await_better_recruits",
            "appraise",
            "note_exclusion",
            "enter",
            "follow_knobs",
            "publish_database_info",
            "review_requests"
        ]
    );
    assert_eq!(
        enrolled(Some(NEWCOMER), DatabaseInfo::Held),
        [
            "greet Again",
            "appraise",
            "note_exclusion",
            "renew",
            "follow_knobs",
            "review_requests"
        ]
    );
    let predecessor = Record {
        worker: WorkerId([6, 6]),
        generation: Generation(9),
    };
    assert_eq!(
        enrolled(Some(predecessor), DatabaseInfo::Wanted),
        [
            "greet Again",
            "appraise",
            "note_exclusion",
            "renew",
            "replace_interface",
            "publish_database_info",
            "follow_knobs",
            "review_requests"
        ]
    );
    let later = Record {
        generation: Generation(4),
        ..NEWCOMER
    };
    assert_eq!(
        enrolled(Some(later), DatabaseInfo::Wanted),
        ["greet Again", "appraise"]
    );
}

#[test]
fn an_office_goes_to_the_expected_holder() {
    let (old, new) = (WorkerId([1, 0]), WorkerId([2, 0]));
    let arrival = |recruit, incumbent| Arrival {
        newcomer: new,
        residence: Residence::Home,
        recruit,
        incumbent,
    };
    let dealings = |arrival| {
        let later = Record {
            generation: Generation(4),
            ..NEWCOMER
        };
        let arrivals = vec![(Office::Ratekeeper, arrival)];
        dealt_with(OURS, Some(later), DatabaseInfo::Held, arrivals).split_off(2)
    };
    assert_eq!(dealings(arrival(Some(old), None)), ["turn_away Ratekeeper"]);
    assert!(dealings(arrival(Some(new), Some(old))).is_empty());
    assert_eq!(
        dealings(arrival(None, None)),
        ["announce Ratekeeper", "seat Ratekeeper"]
    );
    assert_eq!(dealings(arrival(None, Some(new))), ["announce Ratekeeper"]);
    assert_eq!(
        dealings(arrival(None, Some(old))),
        [
            "announce Ratekeeper",
            "dismiss_incumbent Ratekeeper",
            "seat Ratekeeper"
        ]
    );
}
