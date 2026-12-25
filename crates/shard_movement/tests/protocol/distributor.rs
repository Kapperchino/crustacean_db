use std::{
    cell::{Cell, RefCell},
    collections::{BTreeSet, VecDeque},
    ops::Deref,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_shard_movement::{
    distributor::{
        realm::{
            Blueprint, Condition, Custom, Layout, Realm, RealmRules, Relic, Scale, Survey, Work,
        },
        reign::reign,
        resumption::pieces,
    },
    enquiries::MODE_LOCK,
    identity::Id,
    inventory::{Home, Inventory, ModeCheck, Request, Standing, take_inventory},
    jobs::{Crew, Job},
    keyspace::{DATA_MOVES, DISTRIBUTION_MODE, LEASE_OWNER},
    lease::Lease,
    partition::span,
    queue::whole,
    reasons::{CONFIGURATION_CHANGED, MOVE_KEYS_CONFLICT},
    team::Team,
    territory::Wish,
    tuning::Switch,
    urgency::Motive,
};
use futures::{FutureExt, future::pending};

use crate::{
    clock::Clock,
    dice::Dice,
    inventory::Warehouse,
    registry::{FakeMover, cell},
    trial::{CELLS, Trial, finish, server},
};

const DISK_BROKEN: ErrorCode = ErrorCode(1510);

#[derive(Clone, Debug, PartialEq)]
enum Deed {
    Began,
    Held,
    Audited,
    Defined(KeyRange),
    Assigned(KeyRange, Vec<Team>),
    Relocated(KeyRange, Motive),
    Tracked(KeyRange),
    Abandoned(Id),
    Restored(Id),
    Governed,
    Withdrawn,
    Dissolved,
    Cleared,
    ClearedSlowly,
}

#[derive(Clone, Copy, Debug)]
enum Ending {
    Fails(ErrorCode),
    Loses(Id),
    Never,
}

struct Court {
    clock: Clock,
    mover: FakeMover,
    rules: RealmRules,
    scale: Scale,
    customs: Vec<Custom>,
    heirs: Vec<Id>,
    lease: Cell<Lease>,
    inventory: RefCell<Inventory>,
    failed: Cell<Option<Id>>,
    endings: RefCell<VecDeque<Ending>>,
    deeds: RefCell<Vec<Deed>>,
    crew: Crew,
}

#[derive(Clone)]
struct FakeRealm(Rc<Court>);

impl Deref for FakeRealm {
    type Target = Court;

    fn deref(&self) -> &Court {
        &self.0
    }
}

impl FakeRealm {
    fn new(trial: &Trial, customs: Vec<Custom>, endings: &[Ending]) -> Self {
        let switch = |odds| [Switch::Off, Switch::On][usize::from(trial.dice.one_in(odds))];
        Self(Rc::new(Court {
            clock: trial.clock.clone(),
            mover: trial.mover.clone(),
            rules: RealmRules {
                encoded_locations: trial.encoded,
                physical_shards: Switch::Off,
                large_teams: switch(2),
                tenants: switch(2),
                shards_on_large_teams: 2,
            },
            scale: Scale {
                regions: 1,
                team_size: 3,
            },
            customs,
            heirs: trial.team(),
            lease: Cell::default(),
            inventory: RefCell::default(),
            failed: Cell::new(None),
            endings: RefCell::new(endings.iter().copied().collect()),
            deeds: RefCell::default(),
            crew: Crew::default(),
        }))
    }

    fn note(&self, deed: Deed) {
        self.deeds.borrow_mut().push(deed);
    }

    fn deeds(&self) -> Vec<Deed> {
        self.deeds.borrow().clone()
    }

    fn eras(&self) -> Vec<Vec<Deed>> {
        let deeds = self.deeds();
        let eras = deeds.split(|deed| *deed == Deed::Began).skip(1);
        eras.map(<[Deed]>::to_vec).collect()
    }

    fn move_at(&self, index: usize) -> Id {
        let inventory = self.inventory.borrow();
        let restored = inventory.moves.values().nth(index);
        restored.expect("the move was surveyed").record.id
    }
}

impl Hosted for FakeRealm {
    type Host = Clock;

    fn host(&self) -> &Clock {
        &self.0.clock
    }
}

impl Realm for FakeRealm {
    type Mover = FakeMover;

    fn rules(&self) -> &RealmRules {
        &self.0.rules
    }

    fn mover(&self) -> FakeMover {
        self.mover.clone()
    }

    fn open_database(&self) -> FakeMover {
        self.mover.clone()
    }

    fn enlist(&self, work: Work) {
        self.crew.start(work);
    }

    fn hold(&self, lease: Lease) {
        self.lease.set(lease);
        self.note(Deed::Held);
    }

    fn resume_audits(&self) {
        self.note(Deed::Audited);
    }

    fn watch_configuration(&self) -> Operation<()> {
        self.clock.soon(())
    }

    fn blueprint(&self) -> Operation<Blueprint> {
        self.clock.soon(Blueprint {
            scale: self.scale,
            layout: Layout::Logical,
            datacenters: vec![Bytes::from_static(b"dc0")],
            description: "triple".to_owned(),
        })
    }

    fn survey(&self, remote: &[Option<Bytes>]) -> Operation<Survey> {
        let (realm, remote) = (self.clone(), remote.to_vec());
        async move {
            let request = Request {
                lease: realm.lease.get(),
                remote_datacenters: remote,
                mode_check: ModeCheck::Respected,
            };
            let warehouse = Warehouse::new(realm.clock.clone());
            let inventory = take_inventory(realm.mover.clone(), warehouse, request).await?;
            let survey = Survey {
                mode: inventory.mode,
                homes: inventory.homes.len(),
                moves: inventory.moves.len(),
                customs: realm.customs.clone(),
                tombstones: inventory.tombstones.clone(),
            };
            realm.inventory.replace(inventory);
            Ok(survey)
        }
        .boxed_local()
    }

    fn home(&self, index: usize) -> Home {
        self.inventory.borrow().homes[index].clone()
    }

    fn relic(&self, index: usize) -> Relic {
        let inventory = self.inventory.borrow();
        let restored = inventory.moves.values().nth(index).expect("a move");
        let keys = restored.record.range().clone();
        Relic {
            covered: Some(keys.clone()),
            keys,
            condition: match restored.standing {
                Standing::Underway => Condition::Underway,
                Standing::Cancelled => Condition::Cancelled,
            },
            destinations: restored.destinations.clone(),
            description: restored.record.id.to_string(),
        }
    }

    fn renew(&self) {
        self.note(Deed::Began);
        self.failed.set(None);
    }

    fn load_tenants(&self) -> Operation<()> {
        self.clock.soon(())
    }

    fn found(&self) {}

    fn found_physical(&self, _keys: &KeyRange, _teams: &[Team], _shard: u64) {}

    fn define(&self, keys: &KeyRange) {
        self.note(Deed::Defined(keys.clone()));
    }

    fn assign(&self, keys: &KeyRange, teams: &[Team]) {
        self.note(Deed::Assigned(keys.clone(), teams.to_vec()));
    }

    fn track_again(&self, keys: &KeyRange) {
        self.note(Deed::Tracked(keys.clone()));
    }

    fn relocate(&self, wish: Wish) {
        self.note(Deed::Relocated(wish.keys.clone(), wish.motive));
    }

    fn abandon(&self, index: usize) {
        self.note(Deed::Abandoned(self.move_at(index)));
    }

    fn restore(&self, index: usize) {
        self.note(Deed::Restored(self.move_at(index)));
    }

    fn release_government(&self) {}

    fn govern(&self) -> Operation<()> {
        self.note(Deed::Governed);
        let ending = self.endings.borrow_mut().pop_front();
        match ending.unwrap_or(Ending::Never) {
            Ending::Never => pending().boxed_local(),
            Ending::Fails(code) => self.clock.after(1.0, move || Err(Fault::genuine(code))),
            Ending::Loses(server) => {
                let realm = self.clone();
                self.clock.after(1.0, move || {
                    realm.failed.set(Some(server));
                    Err(Fault::genuine(MOVE_KEYS_CONFLICT))
                })
            }
        }
    }

    fn withdraw_tracker(&self) {
        self.note(Deed::Withdrawn);
    }

    fn failed_server(&self) -> Option<Id> {
        self.failed.get()
    }

    fn heirs(&self, failed: Id) -> Vec<Id> {
        let heirs = self.heirs.iter().copied();
        heirs.filter(|heir| *heir != failed).collect()
    }

    fn dissolve_teams(&self) {
        self.note(Deed::Dissolved);
    }

    fn clear_shards(&self) {
        self.note(Deed::Cleared);
    }

    fn clear_shards_slowly(&self) -> Operation<()> {
        self.note(Deed::ClearedSlowly);
        self.clock.soon(())
    }
}

fn customs(dice: &Dice) -> Vec<Custom> {
    let cuts: BTreeSet<usize> = (0..dice.below(4))
        .map(|_| dice.below(CELLS as u64) as usize)
        .chain([0])
        .collect();
    let begins: Vec<Bytes> = cuts.into_iter().map(cell).collect();
    let last = whole();
    let ends = begins.iter().skip(1).chain([last.end()]);
    begins
        .iter()
        .zip(ends)
        .map(|(begin, end)| Custom {
            keys: span(begin, end),
            replicas: dice.below(5) as i32,
            description: "custom".to_owned(),
        })
        .collect()
}

fn ranges(deeds: &[Deed]) -> Vec<KeyRange> {
    let resumed = deeds
        .iter()
        .take_while(|deed| !matches!(deed, Deed::Tracked(_) | Deed::Abandoned(_) | Deed::Governed));
    resumed
        .filter_map(|deed| match deed {
            Deed::Defined(keys) => Some(keys.clone()),
            _ => None,
        })
        .collect()
}

fn unfinished(trial: &mut Trial) {
    (0..trial.dice.below(3)).for_each(|_| {
        let booking = trial.booking();
        let work = trial.start(&booking);
        trial.clock.run_for(trial.dice.below(20) as f64);
        drop(work);
    });
}

#[test]
fn pieces_split_a_range_at_every_custom_boundary() {
    (1..=200).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let customs = customs(&dice);
        let begin = dice.below(CELLS as u64) as usize;
        let end = begin + 1 + dice.below((CELLS - begin) as u64) as usize;
        let keys = span(&cell(begin), &cell(end));
        let expected: Vec<Bytes> = (begin..end)
            .map(cell)
            .filter(|key| {
                key == keys.begin() || customs.iter().any(|custom| custom.keys.begin() == key)
            })
            .collect();
        let pieces = pieces(&keys, &customs);
        let begins: Vec<Bytes> = pieces.iter().map(|piece| piece.begin().clone()).collect();
        assert_eq!(begins, expected);
        assert!(pieces.is_sorted_by(|one, next| one.end() == next.begin()));
        assert_eq!(pieces.last().map(KeyRange::end), Some(keys.end()));
    });
}

#[test]
fn a_reign_gives_every_shard_its_owners() {
    (1..=60).for_each(|seed| {
        let mut trial = Trial::begin(seed);
        unfinished(&mut trial);
        let realm = FakeRealm::new(&trial, customs(&trial.dice), &[]);
        let reign = Job::start(reign(realm.clone()));
        trial.clock.run_for(2000.0);
        assert!(reign.is_running(), "a reign lasts");
        let eras = realm.eras();
        let deeds = eras.last().expect("an era began");
        let ranges = ranges(deeds);
        assert_eq!(ranges.first().map(KeyRange::begin), Some(whole().begin()));
        assert_eq!(ranges.last().map(KeyRange::end), Some(whole().end()));
        assert!(ranges.is_sorted_by(|one, next| one.end() == next.begin()));
        deeds.windows(2).for_each(|pair| {
            if let [Deed::Defined(defined), next] = pair {
                assert!(matches!(next, Deed::Assigned(keys, _) if keys == defined));
            }
        });
        let resumed = deeds.iter().filter_map(|deed| match deed {
            Deed::Abandoned(id) | Deed::Restored(id) => Some(*id),
            _ => None,
        });
        let known: Vec<Id> = realm
            .inventory
            .borrow()
            .moves
            .values()
            .map(|restored| restored.record.id)
            .collect();
        assert_eq!(
            resumed.collect::<Vec<_>>(),
            known,
            "each move is resumed once"
        );
        let stored = trial.mover.rows_under(DATA_MOVES);
        assert_eq!(stored.len(), known.len(), "the tombstones are gone");
        assert_eq!(deeds.last(), Some(&Deed::Governed));
        assert_eq!(trial.clock.faults(), Vec::<String>::new());
    });
}

#[test]
fn a_lost_lease_ends_an_enabled_reign() {
    [MOVE_KEYS_CONFLICT, CONFIGURATION_CHANGED, DISK_BROKEN]
        .into_iter()
        .for_each(|code| {
            (1..=10).for_each(|seed| {
                let trial = Trial::begin(seed);
                let realm = FakeRealm::new(&trial, Vec::new(), &[Ending::Fails(code)]);
                let ended = finish(&trial.clock, &Job::start(reign(realm.clone())));
                assert_eq!(ended.map_err(|fault| fault.code), Err(code));
                let eras = realm.eras();
                assert_eq!(eras.len(), 1);
                let closing = [Deed::Withdrawn, Deed::Dissolved, Deed::ClearedSlowly];
                assert!(eras[0].ends_with(&closing), "{:?}", eras[0]);
            });
        });
}

#[test]
fn a_disabled_distributor_waits_and_reigns_again() {
    (1..=20).for_each(|seed| {
        let trial = Trial::begin(seed);
        let ending = Ending::Fails(MOVE_KEYS_CONFLICT);
        let realm = FakeRealm::new(&trial, Vec::new(), &[ending]);
        let reign = Job::start(reign(realm.clone()));
        while !realm.deeds().contains(&Deed::Governed) {
            trial.clock.run_for(0.1);
        }
        trial.mover.write(DISTRIBUTION_MODE, &0_i32.to_le_bytes());
        trial.mover.write(LEASE_OWNER, &MODE_LOCK.encoded());
        trial.clock.run_for(500.0);
        assert!(reign.is_running(), "a disabled reign waits");
        let governed =
            |deeds: &[Deed]| deeds.iter().filter(|deed| **deed == Deed::Governed).count();
        assert_eq!(governed(&realm.deeds()), 1);
        trial.mover.write(DISTRIBUTION_MODE, &1_i32.to_le_bytes());
        trial.clock.run_for(500.0);
        assert!(reign.is_running());
        assert_eq!(governed(&realm.deeds()), 2);
        assert_eq!(trial.clock.faults(), Vec::<String>::new());
    });
}

#[test]
fn a_failed_server_is_buried_before_the_next_reign() {
    (1..=40).for_each(|seed| {
        let trial = Trial::begin(seed);
        let failed = server(1 + trial.dice.below(3));
        trial.mover.kill(failed);
        let realm = FakeRealm::new(&trial, Vec::new(), &[Ending::Loses(failed)]);
        let reign = Job::start(reign(realm.clone()));
        trial.clock.run_for(3000.0);
        assert!(reign.is_running(), "the next reign lasts");
        assert_eq!(realm.eras().len(), 2);
        assert!(!trial.listed().contains(&failed));
        assert_eq!(trial.mover.mentions(failed), 0);
        trial.mover.check_agreement();
        assert_eq!(trial.clock.faults(), Vec::<String>::new());
    });
}

#[test]
fn a_cancelled_reign_leaves_nothing_behind() {
    (1..=60).for_each(|seed| {
        let trial = Trial::begin(seed);
        let realm = FakeRealm::new(&trial, customs(&trial.dice), &[]);
        let reign = Job::start(reign(realm.clone()));
        trial.clock.run_for(trial.dice.below(80) as f64 / 10.0);
        let began = !realm.deeds().is_empty();
        drop(reign);
        let closing = [Deed::Withdrawn, Deed::Dissolved, Deed::Cleared];
        let deeds = realm.deeds();
        assert_eq!(deeds.ends_with(&closing), began, "{deeds:?}");
        trial.clock.run_for(100.0);
        assert_eq!(realm.deeds(), deeds, "nothing happens afterwards");
        assert_eq!(trial.mover.outstanding(), 0);
    });
}
