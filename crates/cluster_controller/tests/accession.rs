use std::cell::{Cell, RefCell};

use crustacean_cluster_controller::{
    accession::{Chancery, Claim, Durability, Field, Proposal, Tenure, register},
    incumbents::Stage,
    worker::WorkerId,
};
use crustacean_runtime::fault::Fault;

const MASTER: WorkerId = WorkerId([1, 2]);
const STRANGER: WorkerId = WorkerId([3, 4]);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Deed {
    Acknowledge,
    TurnAway,
    CountGenerations,
    Record,
    Configure(Durability),
    Amend(Field),
    Publish,
    Reconsider,
}

struct Office {
    differing: Vec<Field>,
    known: Cell<Tenure>,
    deeds: RefCell<Vec<Deed>>,
}

impl Office {
    fn with(differing: &[Field]) -> Self {
        Self {
            differing: differing.to_vec(),
            known: Cell::new(tenure(MASTER, 5)),
            deeds: RefCell::default(),
        }
    }

    fn act(&self, deed: Deed) {
        self.deeds.borrow_mut().push(deed);
    }
}

impl Chancery for Office {
    fn acknowledge(&self) {
        self.act(Deed::Acknowledge);
    }

    fn known(&self) -> Tenure {
        self.known.get()
    }

    fn turn_away(&self) {
        self.act(Deed::TurnAway);
    }

    fn count_generations(&self) {
        self.act(Deed::CountGenerations);
    }

    fn record(&self) {
        self.act(Deed::Record);
    }

    fn configure(&self, durability: Durability) {
        self.act(Deed::Configure(durability));
    }

    fn draft(&self) {}

    fn differs(&self, field: Field) -> bool {
        self.differing.contains(&field)
    }

    fn amend(&self, field: Field) {
        self.act(Deed::Amend(field));
    }

    fn publish(&self) {
        self.act(Deed::Publish);
    }

    fn reconsider(&self) {
        self.act(Deed::Reconsider);
    }
}

fn tenure(master: WorkerId, registrations: i64) -> Tenure {
    Tenure {
        master,
        registrations,
    }
}

fn claim(tenure: Tenure, stage: Stage) -> Claim {
    Claim {
        tenure,
        stage,
        old_generations: 0,
        proposal: Proposal::Absent,
    }
}

fn deeds(office: &Office, claim: Claim) -> Vec<Deed> {
    assert_eq!(register(office, claim), Ok(()));
    office.deeds.take()
}

#[test]
fn only_newer_registrations_of_the_current_master_count() {
    let stale = [tenure(STRANGER, 6), tenure(MASTER, 5), tenure(MASTER, 4)];
    stale.into_iter().for_each(|stale| {
        let office = Office::with(&[Field::Clients]);
        let deeds = deeds(&office, claim(stale, Stage::Recruiting));
        assert_eq!(deeds, [Deed::Acknowledge, Deed::TurnAway]);
    });
}

#[test]
fn an_unchanged_registration_publishes_nothing() {
    let office = Office::with(&[]);
    let deeds = deeds(&office, claim(tenure(MASTER, 6), Stage::Recruiting));
    let expected = [
        Deed::Acknowledge,
        Deed::CountGenerations,
        Deed::Record,
        Deed::Reconsider,
    ];
    assert_eq!(deeds, expected);
}

#[test]
fn every_changed_field_is_amended_in_order_and_published_once() {
    let office = Office::with(&[Field::RecoveryCount, Field::Stage, Field::Clients]);
    let deeds = deeds(&office, claim(tenure(MASTER, 6), Stage::Recruiting));
    let expected = [
        Deed::Amend(Field::Stage),
        Deed::Amend(Field::Clients),
        Deed::Amend(Field::RecoveryCount),
        Deed::Publish,
        Deed::Reconsider,
    ];
    assert_eq!(deeds[3..], expected);
}

#[test]
fn exclusions_follow_only_a_committed_configuration() {
    let durability = |stage| {
        let office = Office::with(&[]);
        let claim = Claim {
            proposal: Proposal::Present,
            ..claim(tenure(MASTER, 6), stage)
        };
        deeds(&office, claim)[3]
    };
    let tentative = Deed::Configure(Durability::Tentative);
    let committed = Deed::Configure(Durability::Committed);
    assert_eq!(durability(Stage::WritingState), tentative);
    assert_eq!(durability(Stage::AcceptingCommits), committed);
    assert_eq!(durability(Stage::FullyRecovered), committed);
}

#[test]
fn a_full_recovery_with_old_generations_is_refused() {
    let office = Office::with(&[Field::Stage]);
    let claim = Claim {
        old_generations: 1,
        ..claim(tenure(MASTER, 6), Stage::FullyRecovered)
    };
    assert_eq!(register(&office, claim), Err(Fault::INTERNAL));
    assert_eq!(
        office.deeds.take(),
        [Deed::Acknowledge, Deed::CountGenerations]
    );
}
