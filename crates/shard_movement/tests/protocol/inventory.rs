use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    ops::Deref,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_shard_movement::{
    identity::Id,
    inventory::{
        Duty, Inventory, Listing, ModeCheck, Request, Split, Standing, Stock, take_inventory,
    },
    jobs::Job,
    keyspace::{DATA_MOVES, DISTRIBUTION_MODE, HEALTHY_ZONE, owned_by},
    lease::Lease,
    mover::Mover,
    queue::whole,
    reasons::MOVE_KEYS_CONFLICT,
    records::{MoveRecord, Phase},
};

use crate::{
    clock::Clock,
    registry::{FakeTransaction, cell},
    trial::{CELLS, Trial, finish, founder},
};

pub struct Warehouse {
    clock: Clock,
    admitted: Rc<RefCell<BTreeSet<Id>>>,
}

impl Warehouse {
    pub fn new(clock: Clock) -> Self {
        Self {
            clock,
            admitted: Rc::default(),
        }
    }
}

impl Stock<FakeTransaction> for Warehouse {
    fn load_ranges(&self) -> Operation<()> {
        self.clock.soon(())
    }

    fn load_workers(&self, _transaction: &FakeTransaction) -> Operation<()> {
        self.clock.soon(())
    }

    fn admit(&self, listing: &Bytes) -> Result<Listing, Fault> {
        let id = Id::decoded(listing.first_chunk().expect("a listing names a server"));
        self.admitted.borrow_mut().insert(id);
        Ok(Listing {
            id,
            datacenter: Some(founder(id.first()).datacenter),
            duty: Duty::Storage,
        })
    }
}

#[derive(Debug)]
struct Survey {
    inventory: Inventory,
    admitted: BTreeSet<Id>,
}

impl Deref for Survey {
    type Target = Inventory;

    fn deref(&self) -> &Inventory {
        &self.inventory
    }
}

type Outcome = Result<Survey, crustacean_runtime::fault::Fault>;

fn take(trial: &Trial, remote: &[&'static str], lease: Lease, mode_check: ModeCheck) -> Outcome {
    let request = Request {
        lease,
        remote_datacenters: remote
            .iter()
            .map(|name| Some(Bytes::from_static(name.as_bytes())))
            .collect(),
        mode_check,
    };
    let found = Rc::new(RefCell::new(None));
    let kept = found.clone();
    let warehouse = Warehouse::new(trial.clock.clone());
    let admitted = warehouse.admitted.clone();
    let work = take_inventory(trial.mover.clone(), warehouse, request);
    let job = Job::start(async move {
        kept.replace(Some(work.await?));
        Ok(())
    });
    finish(&trial.clock, &job)?;
    Ok(Survey {
        inventory: found.take().expect("a finished survey has a result"),
        admitted: admitted.take(),
    })
}

fn in_region(server: &Id, remote: &[&str]) -> bool {
    let datacenter = founder(server.first()).datacenter;
    remote.iter().any(|name| name.as_bytes() == datacenter)
}

fn divided(servers: &[Id], remote: &[&str]) -> Split {
    let (remote, primary) = servers.iter().partition(|server| in_region(server, remote));
    Split { primary, remote }
}

#[test]
fn an_inventory_agrees_with_the_registry() {
    (1..=150).for_each(|seed| {
        let mut trial = Trial::begin(seed);
        let remote: &[&'static str] = [&[][..], &["dc1"], &["dc7"]][trial.dice.below(3) as usize];
        (0..trial.dice.below(4)).for_each(|_| {
            let booking = trial.booking();
            finish(&trial.clock, &trial.start(&booking)).expect("the move ends");
        });
        let interrupted = trial.booking();
        let job = trial.start(&interrupted);
        trial.clock.run_for(trial.dice.below(4000) as f64 / 100.0);
        drop(job);
        trial.clock.run_for(1.0);
        let inventory = take(&trial, remote, trial.lease, ModeCheck::Respected);
        let inventory = inventory.expect("the survey ends");

        let last = inventory.homes.last().expect("the survey has an end");
        assert_eq!(last.begin, *whole().end());
        assert!(
            inventory
                .homes
                .is_sorted_by(|one, next| one.begin < next.begin)
        );
        (0..CELLS).for_each(|place| {
            let after = inventory
                .homes
                .partition_point(|home| home.begin <= cell(place));
            let home = &inventory.homes[after - 1];
            let placement = trial.mover.placement(place);
            assert_eq!(home.sources, divided(&placement.sources, remote));
            assert_eq!(home.destination_move, placement.destination_move);
            let destinations = home.destinations.clone().unwrap_or_default();
            assert_eq!(destinations, divided(&placement.destinations, remote));
            assert_eq!(
                home.destinations.is_some(),
                !placement.destinations.is_empty()
            );
            assert!(inventory.primary_teams.contains(&home.sources.primary));
            let remotes = inventory.remote_teams.contains(&home.sources.remote);
            assert_eq!(remotes, !remote.is_empty());
        });

        let listed: BTreeSet<Id> = trial.listed().into_iter().collect();
        assert_eq!(inventory.admitted, listed);

        let stored = trial.mover.rows_under(DATA_MOVES);
        assert_eq!(
            inventory.moves.len() + inventory.tombstones.len(),
            stored.len()
        );
        inventory.moves.values().for_each(|restored| {
            let range = restored.record.range();
            let sound = (0..CELLS)
                .filter(|place| range.contains(&cell(*place)))
                .map(|place| trial.mover.placement(place))
                .all(|placement| placement.destination_move == restored.record.id);
            assert_eq!(restored.standing == Standing::Underway, sound);
        });
        assert_eq!(trial.clock.faults(), Vec::<String>::new());
    });
}

#[test]
fn a_disabled_distributor_surveys_nothing() {
    (1..=20).for_each(|seed| {
        let trial = Trial::begin(seed);
        trial.mover.write(DISTRIBUTION_MODE, &0_i32.to_le_bytes());
        let respected = take(&trial, &[], trial.lease, ModeCheck::Respected);
        let respected = respected.expect("the survey ends");
        assert_eq!((respected.mode, respected.homes.len()), (0, 0));
        assert_eq!(respected.admitted, BTreeSet::new());
        let skipped = take(&trial, &[], trial.lease, ModeCheck::Skipped);
        assert!(skipped.expect("the survey ends").homes.len() > 1);
        trial.mover.disable();
        let disabled = take(&trial, &[], trial.lease, ModeCheck::Skipped);
        assert_eq!(disabled.expect("the survey ends").homes, []);
    });
}

#[test]
fn an_inventory_needs_the_lease() {
    (1..=20).for_each(|seed| {
        let trial = Trial::begin(seed);
        let taken = Job::start(Lease::take(trial.mover.clone()));
        finish(&trial.clock, &taken).expect("the lease is free");
        let outcome = take(&trial, &[], trial.lease, ModeCheck::Respected);
        assert_eq!(
            outcome.map_err(|fault| fault.code).err(),
            Some(MOVE_KEYS_CONFLICT)
        );
    });
}

#[test]
fn a_zone_is_healthy_until_its_version_passes() {
    let zone = |name: &[u8], until: i64| {
        let release = 0x0fdb_00b0_6201_0001_u64.to_le_bytes();
        let length = (name.len() as u32).to_le_bytes();
        [&release[..], &length, name, &until.to_le_bytes()].concat()
    };
    let expected = BTreeMap::from([
        (zone(b"here", i64::MAX), Some(Bytes::from_static(b"here"))),
        (zone(b"here", 0), None),
        (
            zone(b"IgnoreSSFailures", 0),
            Some(Bytes::from_static(b"IgnoreSSFailures")),
        ),
    ]);
    expected.into_iter().for_each(|(value, healthy)| {
        let trial = Trial::begin(3);
        trial.mover.write(HEALTHY_ZONE, &value);
        let found = take(&trial, &[], trial.lease, ModeCheck::Respected);
        assert_eq!(found.expect("the survey ends").healthy_zone, healthy);
        assert!(trial.clock.now() > 0.0);
    });
}

#[test]
fn a_restored_move_must_match_its_shards() {
    (1..=40).map(|seed| 2 * seed + 1).for_each(|seed| {
        let mut trial = Trial::begin(seed);
        trial.clock.calm();
        let booking = trial.booking();
        finish(&trial.clock, &trial.start(&booking)).expect("the move ends");
        let id = Id([99, 0x1_0000]);
        let mut record = MoveRecord::begun(id);
        record.ranges = vec![booking.shipment.keys.clone()];
        record.phase = Phase::Running;
        let key = owned_by(DATA_MOVES, id);
        trial.mover.write(&key, &trial.mover.encode_move(&record));
        let tombstone = Id([98, 0x1_0000]);
        let value = trial.mover.encode_move(&MoveRecord::tombstone(tombstone));
        trial.mover.write(&owned_by(DATA_MOVES, tombstone), &value);
        let inventory = take(&trial, &[], trial.lease, ModeCheck::Respected);
        let inventory = inventory.expect("the survey ends");
        let standings = inventory.moves.values().map(|restored| restored.standing);
        assert_eq!(standings.collect::<Vec<_>>(), [Standing::Cancelled]);
        assert_eq!(inventory.tombstones, [tombstone]);
    });
}
