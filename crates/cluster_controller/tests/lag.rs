mod bench;

use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use bench::Bench;
use crustacean_cluster_controller::{
    configuration::Extent,
    incumbents::{LogPlace, Stage},
    lag::{
        Journal, LagTracker, Landscape, LogIndex, Regions, Representatives, Side, Sighting,
        Topology, Yardstick,
    },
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
    Forget,
    Engage(Representatives),
    Publish(i64),
    Reconsider,
}

#[derive(Default)]
struct Record {
    versions: VecDeque<i64>,
    deeds: Vec<Deed>,
}

#[derive(Clone)]
struct Continent {
    host: Bench,
    landscape: Landscape,
    record: Rc<RefCell<Record>>,
}

const NOBODY: Representatives = Representatives {
    primary: None,
    remote: None,
};

const BOTH: Representatives = Representatives {
    primary: Some(LogIndex { set: 2, log: 1 }),
    remote: Some(LogIndex { set: 1, log: 1 }),
};

fn sighting(place: LogPlace, set: usize) -> Sighting {
    let index = LogIndex { set, log: 1 };
    Sighting { place, index }
}

fn paired(stage: Stage) -> Landscape {
    Landscape {
        stage,
        extent: Extent::ManyRegions,
        logs: vec![
            sighting(LogPlace::Primary, 0),
            sighting(LogPlace::Remote, 1),
            sighting(LogPlace::Primary, 2),
        ],
    }
}

impl Continent {
    fn new(landscape: Landscape, versions: &[i64]) -> Self {
        Self {
            host: Bench::seeded(2, Setting::Simulated).resting(versions.len() / 2),
            landscape,
            record: Rc::new(RefCell::new(Record {
                versions: versions.iter().copied().collect(),
                deeds: Vec::new(),
            })),
        }
    }

    fn deeds(&self) -> Vec<Deed> {
        let tracker = LagTracker {
            regions: self.clone(),
            yardstick: Yardstick {
                interval: 1.0,
                tolerated: 100,
            },
            journal: Journal::silent_for(5.0),
        };
        assert_eq!(tracker.track().now_or_never(), None);
        self.record.borrow().deeds.clone()
    }

    fn note(&self, deed: Deed) {
        self.record.borrow_mut().deeds.push(deed);
    }
}

impl Regions for Continent {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn landscape(&self) -> Landscape {
        self.landscape.clone()
    }

    fn change(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn engage(&self, representatives: Representatives) {
        self.note(Deed::Engage(representatives));
    }

    fn upheaval(&self) -> Operation<()> {
        pending::<Result<(), Fault>>().boxed_local()
    }

    fn measure(&self, _side: Side) -> Operation<i64> {
        match self.record.borrow_mut().versions.pop_front() {
            None => pending().boxed_local(),
            Some(version) => ready(Ok(version)).boxed_local(),
        }
    }

    fn forget(&self) {
        self.note(Deed::Forget);
    }

    fn publish(&self, difference: i64) {
        self.note(Deed::Publish(difference));
    }

    fn reconsider(&self) {
        self.note(Deed::Reconsider);
    }
}

#[test]
fn the_last_known_logs_stand_for_their_regions() {
    let expected = Topology::Regional(BOTH);
    assert_eq!(paired(Stage::AllLogsRecruited).topology(), expected);
    let early = paired(Stage::AcceptingCommits).topology();
    assert_eq!(early, Topology::Regional(NOBODY));
}

#[test]
fn a_lone_region_never_lags() {
    let landscape = Landscape {
        extent: Extent::OneRegion,
        ..paired(Stage::AcceptingCommits)
    };
    let continent = Continent::new(landscape, &[]);
    let expected = [Deed::Forget, Deed::Publish(0), Deed::Reconsider];
    assert_eq!(continent.deeds(), expected);
}

#[test]
fn only_a_newly_tolerable_difference_is_reconsidered() {
    let versions = [500, 100, 550, 500, 0, 7, 600, 590, 900, 700, 910, 900];
    let continent = Continent::new(paired(Stage::FullyRecovered), &versions);
    let expected = [
        Deed::Forget,
        Deed::Engage(BOTH),
        Deed::Publish(400),
        Deed::Publish(50),
        Deed::Reconsider,
        Deed::Publish(10),
        Deed::Publish(200),
        Deed::Publish(10),
        Deed::Reconsider,
    ];
    assert_eq!(continent.deeds(), expected);
}

#[test]
fn a_region_without_its_counterpart_is_held_but_not_measured() {
    let landscape = Landscape {
        logs: vec![sighting(LogPlace::Remote, 1)],
        ..paired(Stage::FullyRecovered)
    };
    let held = Representatives {
        primary: None,
        ..BOTH
    };
    let continent = Continent::new(landscape, &[500, 100]);
    assert_eq!(continent.deeds(), [Deed::Forget, Deed::Engage(held)]);
}

#[test]
fn a_recovery_lets_go_of_the_logs_it_knew() {
    let continent = Continent::new(paired(Stage::AcceptingCommits), &[500, 100]);
    assert_eq!(continent.deeds(), [Deed::Forget, Deed::Engage(NOBODY)]);
}
