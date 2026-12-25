mod bench;

use std::{cell::RefCell, collections::VecDeque, future::pending, rc::Rc};

use bench::Bench;
use crustacean_cluster_controller::{
    class::Fitness,
    precedence::{
        Announcement, Calendar, Candidate, DataCenter, Elector, Precinct, Preference, Proposal,
        Proximity, Sequence, Succession,
    },
    worker::Candidacy,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Operation, Setting},
};
use futures::{FutureExt, future::ready};

#[derive(Clone, Debug, PartialEq, Eq)]
enum Deed {
    Propose(Sequence),
    Adopt(Sequence),
    InformController(Proximity),
    Inform(usize, Proximity),
}

struct Hall {
    desired: VecDeque<Option<Preference>>,
    proposal: Proposal,
    controller: Candidate,
    others: Vec<Elector>,
    deeds: Vec<Deed>,
}

#[derive(Clone)]
struct Town {
    host: Bench,
    hall: Rc<RefCell<Hall>>,
}

const CALENDAR: Calendar = Calendar {
    registration: 1.0,
    quiet: 15.0,
    rank: 1.0,
};

fn place(name: &str) -> DataCenter {
    Some(name.as_bytes().to_vec())
}

fn preference(names: &[&str]) -> Preference {
    Preference(names.iter().map(|name| place(name)).collect())
}

fn elector(index: usize, home: &str, fitness: Fitness, candidacy: Candidacy) -> Elector {
    Elector {
        index,
        candidate: Candidate {
            data_center: place(home),
            proximity: Proximity::Unknown,
        },
        fitness,
        candidacy,
    }
}

impl Town {
    fn new(naps: usize, controller: Proximity, desired: Option<Preference>) -> Self {
        Self {
            host: Bench::seeded(3, Setting::Simulated).resting(naps),
            hall: Rc::new(RefCell::new(Hall {
                proposal: Proposal {
                    sequence: Sequence::OthersFirst,
                    preference: desired.clone(),
                },
                desired: [desired].into(),
                controller: Candidate {
                    data_center: place("east"),
                    proximity: controller,
                },
                others: vec![
                    elector(0, "west", Fitness::Worst, Candidacy::Eligible),
                    elector(1, "east", Fitness::Best, Candidacy::Eligible),
                    elector(2, "west", Fitness::Best, Candidacy::Withdrawn),
                    elector(3, "west", Fitness::Best, Candidacy::Eligible),
                ],
                deeds: Vec::new(),
            })),
        }
    }

    fn succession(&self) -> Succession<Self> {
        Succession {
            precinct: self.clone(),
            calendar: CALENDAR,
        }
    }

    fn deeds(&self) -> Vec<Deed> {
        self.hall.borrow().deeds.clone()
    }

    fn note(&self, deed: Deed) {
        self.hall.borrow_mut().deeds.push(deed);
    }
}

impl Precinct for Town {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn desired(&self) -> Option<Preference> {
        let mut hall = self.hall.borrow_mut();
        hall.desired.pop_front().flatten()
    }

    fn desired_change(&self) -> Operation<()> {
        match self.hall.borrow().desired.len() {
            0 | 1 => pending().boxed_local(),
            _ => ready(Ok(())).boxed_local(),
        }
    }

    fn proposal(&self) -> Proposal {
        self.hall.borrow().proposal.clone()
    }

    fn proposal_change(&self) -> Operation<()> {
        pending::<Result<(), Fault>>().boxed_local()
    }

    fn propose(&self, proposal: &Proposal) {
        self.hall.borrow_mut().proposal = proposal.clone();
        self.note(Deed::Propose(proposal.sequence));
    }

    fn adopt(&self, proposal: &Proposal) {
        self.note(Deed::Adopt(proposal.sequence));
    }

    fn controller(&self) -> Candidate {
        self.hall.borrow().controller.clone()
    }

    fn inform_controller(&self, proximity: Proximity) {
        self.hall.borrow_mut().controller.proximity = proximity;
        self.note(Deed::InformController(proximity));
    }

    fn others(&self) -> Vec<Elector> {
        self.hall.borrow().others.clone()
    }

    fn inform(&self, announcement: Announcement) {
        let Announcement { index, proximity } = announcement;
        self.hall.borrow_mut().others[index].candidate.proximity = proximity;
        self.note(Deed::Inform(index, proximity));
    }
}

#[test]
fn proximity_follows_the_order_of_preference() {
    let known = |names: &[&str], home| preference(names).proximity(&place(home));
    assert_eq!(known(&[], "east"), Proximity::Unknown);
    assert_eq!(known(&["east"], "east"), Proximity::Preferred);
    assert_eq!(known(&["east"], "west"), Proximity::NotPreferred);
    assert_eq!(known(&["east", "west"], "east"), Proximity::Primary);
    assert_eq!(known(&["east", "west"], "west"), Proximity::Remote);
    assert_eq!(known(&["east", "west", "north"], "north"), Proximity::Bad);
}

#[test]
fn a_controller_that_gains_goes_first() {
    let town = Town::new(20, Proximity::Unknown, Some(preference(&["east", "west"])));
    assert_eq!(town.succession().follow_desired().now_or_never(), None);
    let expected = [
        Deed::Propose(Sequence::ControllerFirst),
        Deed::InformController(Proximity::Primary),
    ];
    assert_eq!(town.deeds(), expected);
}

#[test]
fn a_controller_that_loses_waits_for_the_others() {
    let town = Town::new(20, Proximity::Primary, Some(preference(&["west", "east"])));
    assert_eq!(town.succession().follow_desired().now_or_never(), None);
    let expected = [
        Deed::Propose(Sequence::OthersFirst),
        Deed::Inform(1, Proximity::Remote),
        Deed::Inform(3, Proximity::Primary),
        Deed::Inform(0, Proximity::Primary),
        Deed::Inform(2, Proximity::Primary),
    ];
    assert_eq!(town.deeds(), expected);
}

#[test]
fn the_second_half_follows_after_the_quiet_period() {
    let town = Town::new(20, Proximity::Primary, Some(preference(&["west", "east"])));
    assert_eq!(town.succession().follow_proposals().now_or_never(), None);
    let expected = [
        Deed::Adopt(Sequence::OthersFirst),
        Deed::InformController(Proximity::Remote),
    ];
    assert_eq!(town.deeds(), expected);
}

#[test]
fn nobody_is_told_twice() {
    let wish = preference(&["west", "east"]);
    let town = Town::new(20, Proximity::Primary, Some(wish.clone()));
    town.hall.borrow_mut().desired.push_back(Some(wish));
    assert_eq!(town.succession().follow_desired().now_or_never(), None);
    let informed = town
        .deeds()
        .into_iter()
        .filter(|deed| matches!(deed, Deed::Inform(..)));
    assert_eq!(informed.count(), 4);
}
