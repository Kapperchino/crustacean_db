use std::{collections::BTreeSet, rc::Rc};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::fault::Fault;
use crustacean_shard_movement::{
    booking::{Booking, Rivals},
    founding::{Founder, Founding},
    identity::Id,
    jobs::Job,
    keyspace::{CHECKPOINTS, DATA_MOVES, SERVER_TAGS},
    lease::Lease,
    membership::{Recruit, enroll},
    mover::{Shipment, Stage},
    partition::span,
    protocol::transfer,
    salvage::{Salvage, clean_up},
    tuning::Switch,
};

use crate::{
    clock::Clock,
    dice::Dice,
    registry::{FakeMover, cell, rules},
};

pub const CELLS: usize = 12;
pub const SERVERS: u64 = 8;
pub const PATIENCE: f64 = 4000.0;

pub fn server(number: u64) -> Id {
    Id([number, 7])
}

pub fn founder(number: u64) -> Founder {
    Founder {
        id: server(number),
        datacenter: Bytes::from(format!("dc{}", number % 2)),
        listing: Bytes::copy_from_slice(&server(number).encoded()),
        entries: Vec::new(),
    }
}

pub struct Trial {
    pub dice: Dice,
    pub clock: Clock,
    pub mover: FakeMover,
    pub lease: Lease,
    pub encoded: Switch,
    pub moves: u64,
}

pub fn finish<T: Clone + 'static>(clock: &Clock, job: &Job<T>) -> Result<T, Fault> {
    let mut waited = 0.0;
    while job.is_running() && waited < PATIENCE {
        clock.run_for(10.0);
        waited += 10.0;
    }
    let outcome = job.outcome().outcome().clone();
    outcome.expect("the work ends")
}

impl Trial {
    pub fn begin(seed: u64) -> Self {
        let dice = Dice::seeded(seed);
        let clock = Clock::new(dice.clone());
        let encoded = [Switch::Off, Switch::On][(seed % 2) as usize];
        let rules = rules(&dice, encoded);
        let founding = Founding {
            naming: rules.naming,
            founders: [3, 1, 2].map(founder).to_vec(),
            change: Id([1, 2]),
            shard: encoded.is_on().then_some(Id([dice.roll(), 0x500])),
        };
        let mover = FakeMover::founded(clock.clone(), rules, CELLS, founding.writes());
        mover.check_agreement();
        let trial = Self {
            lease: Lease::default(),
            moves: 0,
            dice,
            clock,
            mover,
            encoded,
        };
        (4..=SERVERS).for_each(|number| trial.recruit(number));
        let lease = finish(&trial.clock, &Job::start(Lease::take(trial.mover.clone())));
        Self {
            lease: lease.expect("the lease is free"),
            ..trial
        }
    }

    pub fn recruit(&self, number: u64) {
        let founder = founder(number);
        let recruit = Recruit {
            id: founder.id,
            pair: None,
            datacenter: founder.datacenter,
            bans: vec![Bytes::from_static(b"\xff/conf/excluded/1")],
            bans_by_place: Vec::new(),
            listing: founder.listing,
        };
        let refused = |outcome: Result<_, Fault>| {
            outcome.map_or_else(
                |fault| assert_eq!(fault.code, ErrorCode(1200)),
                |_enrolled| (),
            )
        };
        let enrolled = finish(
            &self.clock,
            &Job::start(enroll(self.mover.clone(), recruit)),
        );
        refused(enrolled);
    }

    pub fn listed(&self) -> Vec<Id> {
        let rows = self.mover.rows_under(SERVER_TAGS);
        rows.iter()
            .map(|row| {
                let id = row.key[SERVER_TAGS.len()..].first_chunk();
                Id::decoded(id.expect("the key names a server"))
            })
            .collect()
    }

    pub fn team(&self) -> Vec<Id> {
        let mut servers = self.listed();
        while servers.len() > 3 {
            servers.remove(self.dice.below(servers.len() as u64) as usize);
        }
        servers
    }

    pub fn keys(&self) -> KeyRange {
        let begin = self.dice.below(CELLS as u64) as usize;
        let end = begin + 1 + self.dice.below((CELLS - begin) as u64) as usize;
        match end {
            CELLS => span(&cell(begin), &Bytes::from_static(b"\xff\xff")),
            _ => span(&cell(begin), &cell(end)),
        }
    }

    pub fn booking(&mut self) -> Booking {
        self.moves += 1;
        let team: Rc<[Id]> = self.team().into();
        Booking {
            id: Id([self.moves, 0x1_0000 + self.dice.below(3)]),
            shipment: Shipment {
                keys: self.keys(),
                healthy: team.clone(),
                team,
                lease: self.lease,
                remote: [Switch::Off, Switch::On][self.dice.below(2) as usize],
            },
            rivals: Rivals::Cancelled,
        }
    }

    pub fn start(&self, booking: &Booking) -> Job {
        Job::start(transfer(self.mover.clone(), booking.clone()))
    }

    pub fn salvage(&self, booking: &Booking) {
        let order = Salvage {
            id: booking.id,
            keys: booking.shipment.keys.clone(),
            lease: self.lease,
            stage: Stage::Clearing,
        };
        let work = clean_up(self.mover.clone(), order, Some(Rc::new(self.mover.clone())));
        finish(&self.clock, &Job::start(work)).expect("a cancelled move is cleaned up");
        self.clock.run_for(60.0);
    }

    pub fn check_idle(&self) {
        self.check_settled();
        assert_eq!(self.mover.rows_under(CHECKPOINTS), []);
    }

    pub fn check_settled(&self) {
        self.mover.check_agreement();
        assert_eq!(self.mover.outstanding(), 0, "every permit came back");
        assert_eq!(self.clock.faults(), Vec::<String>::new());
        assert_eq!(self.mover.rows_under(DATA_MOVES), []);
    }

    pub fn check_owner(&self, booking: &Booking) {
        let team: BTreeSet<Id> = booking.shipment.team.iter().copied().collect();
        (0..CELLS)
            .filter(|place| booking.shipment.keys.contains(&cell(*place)))
            .for_each(|place| {
                let placement = self.mover.placement(place);
                let sources: BTreeSet<Id> = placement.sources.iter().copied().collect();
                assert_eq!(sources, team, "the team owns the range");
                assert_eq!(placement.destinations, []);
            });
    }
}
