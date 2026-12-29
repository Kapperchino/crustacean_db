#[allow(dead_code)]
#[path = "../../storage/tests/machine/mod.rs"]
mod machine;

use std::{
    cell::Cell,
    collections::BTreeMap,
    env,
    rc::Rc,
    sync::atomic::{AtomicUsize, Ordering},
};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_native_redwood::{
    ground::Ground,
    store::{NativeStore, Pantry, Sizes},
};
use crustacean_redwood_pager::platform::Presence;
use crustacean_redwood_tree::foundation::{Authentication, Mode, Wishes, World};
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage::table::{Limits, Order};
use futures::FutureExt;
use machine::{Dice, Disk, Machine, for_each_seed};

const PATH: &str = "store.redwood-v1";
const NUMBER: &[u8] = b"!number";
const KEYS: u64 = 400;
const SEEDS: u64 = 100;
const SIZES: Sizes = Sizes {
    page: 8192,
    extent: 1 << 20,
    growth_pages: 100,
    cleanup_window: 0,
};
const WISHES: Wishes = Wishes {
    mode: Some(Mode::Disabled),
    encoding: None,
    authentication: Authentication::Absent,
    world: World::Real,
};
const EVERYTHING: Limits = Limits {
    rows: usize::MAX >> 1,
    bytes: i64::MAX >> 1,
};

impl Ground for Machine {
    fn presence(&self, path: &str) -> Presence {
        match self.file_names().iter().any(|name| name == path) {
            true => Presence::Existing,
            false => Presence::Absent,
        }
    }
}

type Contents = BTreeMap<Bytes, Bytes>;

struct Town {
    dice: Dice,
    machine: Machine,
    pantry: Pantry,
    store: NativeStore<Machine>,
    states: BTreeMap<u64, Contents>,
    submitted: u64,
    acknowledged: Rc<Cell<u64>>,
    cuts: usize,
    ahead: usize,
}

fn key(number: u64) -> Bytes {
    Bytes::from(format!("key/{number:05}"))
}

fn opened(machine: &Machine, pantry: Pantry) -> NativeStore<Machine> {
    let store = NativeStore::open(machine.clone(), PATH.to_owned(), pantry, SIZES, WISHES);
    let opening = store.opened();
    machine.wait_for(opening).expect("the store opens");
    store
}

impl Town {
    fn new(seed: u64) -> Self {
        let dice = Dice::seeded(seed);
        let machine = Machine::new(dice.clone());
        let pantry = Pantry::for_the_process(1 << 20);
        Self {
            store: opened(&machine, pantry),
            dice,
            machine,
            pantry,
            states: BTreeMap::from([(0, Contents::new())]),
            submitted: 0,
            acknowledged: Rc::default(),
            cuts: 0,
            ahead: 0,
        }
    }

    fn commit(&mut self) {
        let mut contents = self.states[&self.submitted].clone();
        (0..self.dice.below(60)).for_each(|_| match self.dice.below(25) {
            0 => {
                let begin = self.dice.below(KEYS);
                let end = begin + 1 + self.dice.below(KEYS);
                let range = KeyRange::new(key(begin), key(end)).unwrap();
                self.store.clear(&range);
                contents.retain(|key, _| key < range.begin() || key >= range.end());
            }
            fate => {
                let length = match fate {
                    1 => self.dice.below(60_000),
                    _ => self.dice.below(500),
                };
                let value = Bytes::from(vec![self.dice.roll() as u8; length as usize]);
                let key = key(self.dice.below(KEYS));
                self.store.set(&key, &value);
                contents.insert(key, value);
            }
        });
        self.submitted += 1;
        let number = self.submitted;
        self.store.set(NUMBER, &number.to_le_bytes());
        contents.insert(NUMBER.into(), number.to_le_bytes().to_vec().into());
        self.states.insert(number, contents);
        let acknowledged = self.acknowledged.clone();
        let committed = self.store.commit();
        self.machine.wait_later(Box::pin(async move {
            if committed.await.is_ok() {
                acknowledged.set(number);
            }
        }));
    }

    fn found(&self) -> Contents {
        let range = KeyRange::everything();
        let rows = self.store.scan(&range, EVERYTHING, Order::Ascending);
        let rows = self.machine.wait_for(rows).expect("every page is sound");
        rows.into_iter().map(|row| (row.key, row.value)).collect()
    }

    fn cut(&mut self) {
        let survivor = self.machine.crash();
        self.machine = survivor;
        self.store = opened(&self.machine, self.pantry);
        let found = self.found();
        let number = found.get(NUMBER).map_or(0, |number| {
            u64::from_le_bytes(number[..].try_into().unwrap())
        });
        let acknowledged = self.acknowledged.get();
        assert!(
            number >= acknowledged,
            "{acknowledged} was acknowledged, the store holds {number}"
        );
        assert!(found == self.states[&number], "state {number} is not whole");
        self.ahead += usize::from(number > acknowledged);
        self.states.retain(|known, _| *known == number);
        self.submitted = number;
        self.acknowledged.set(number);
        self.cuts += 1;
    }

    fn step(&mut self) {
        match self.dice.below(30) {
            0 => self.cut(),
            1..14 => self.commit(),
            _ => (0..self.dice.below(200)).for_each(|_| {
                self.machine.step();
            }),
        }
    }
}

fn explore(seed: u64) -> Town {
    let mut world = Town::new(seed);
    (0..300).for_each(|_| world.step());
    world.cut();
    world
}

#[test]
#[should_panic(expected = "a scoped thread panicked")]
fn a_disk_that_lies_about_its_syncs_is_noticed() {
    for_each_seed(1..=20, |seed| {
        let mut world = Town::new(seed);
        (0..300).for_each(|_| {
            world.machine.turn(Disk::Deceitful);
            world.step();
        });
    });
}

#[test]
fn a_power_cut_leaves_one_whole_committed_state() {
    let seeds = env::var("CRUSTACEAN_SEEDS").map_or(SEEDS, |seeds| seeds.parse().unwrap());
    let (cuts, ahead) = (AtomicUsize::new(0), AtomicUsize::new(0));
    for_each_seed(1..=seeds, |seed| {
        let world = explore(seed);
        cuts.fetch_add(world.cuts, Ordering::Relaxed);
        ahead.fetch_add(world.ahead, Ordering::Relaxed);
    });
    let (cuts, ahead) = (cuts.into_inner(), ahead.into_inner());
    println!("{cuts} power cuts, {ahead} of them kept a commit nobody was told about");
    assert!(cuts > 5 * seeds as usize && ahead > 0);
}

fn ending(store: &NativeStore<Machine>) -> Rc<Cell<Option<Fault>>> {
    let ending = Rc::new(Cell::new(None));
    let seen = ending.clone();
    let failure: Operation<()> = store.failure();
    let noting = failure.map(move |outcome| seen.set(outcome.err()));
    crustacean_runtime::tasks::TaskId::detach(noting.boxed_local());
    ending
}

fn a_disk_fails(seed: u64, disk: Disk) {
    let mut world = Town::new(seed);
    (0..5).for_each(|_| world.commit());
    while world.acknowledged.get() < 5 {
        assert!(world.machine.step());
    }
    let ending = ending(&world.store);
    world.machine.turn(disk);
    (0..5).for_each(|_| world.commit());
    (0..5_000).for_each(|_| {
        world.machine.step();
    });
    assert_eq!(ending.get(), Some(Fault::IO));
    world.machine.turn(Disk::Working);
    let before = world.acknowledged.get();
    (0..5).for_each(|_| world.commit());
    (0..5_000).for_each(|_| {
        world.machine.step();
    });
    assert_eq!(world.acknowledged.get(), before);
    world.cut();
}

#[test]
fn a_failed_sync_ends_the_store_for_good() {
    for_each_seed(1..=60, |seed| a_disk_fails(seed, Disk::Unsyncable));
}

#[test]
fn a_full_disk_ends_the_store_for_good() {
    for_each_seed(1..=60, |seed| a_disk_fails(seed, Disk::Full));
}
