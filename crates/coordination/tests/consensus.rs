mod town;

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_coordination::{
    codec::Coded,
    generation::Generation,
    register::Register,
    state::{CoordinatedState, Lag, Slowness, StateSettings, consensus},
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Host, tasks::TaskId};
use futures::future::join;
use town::{Cluster, Mood, Town, for_each_seed};

const CONFLICT: Fault = Fault::genuine(ErrorCode::COORDINATED_STATE_CONFLICT);
const CONNECTION: &str = "test:state@1.0.0.1:1";
const UNREST: f64 = 120.0;
const END: f64 = 400.0;
const SETTINGS: StateSettings = StateSettings {
    lag: Lag {
        slowness: Slowness::Occasional,
        longest: 1.0,
    },
    conflict_interval: 1.0,
};

type History = Vec<u64>;

#[derive(Default)]
struct Chronicle {
    latest: RefCell<History>,
    entries: Cell<u64>,
    conflicts: Cell<usize>,
}

impl Chronicle {
    fn entry(&self) -> u64 {
        self.entries.set(self.entries.get() + 1);
        self.entries.get()
    }

    fn acknowledged(&self) -> usize {
        self.latest.borrow().len()
    }

    fn acknowledge(&self, history: History, known: usize) {
        let mut latest = self.latest.borrow_mut();
        assert!(history.len() > known, "a completed write was not read");
        let (shorter, longer) = match history.len() > latest.len() {
            true => (&*latest, &history),
            false => (&history, &*latest),
        };
        assert!(
            longer.starts_with(shorter),
            "{history:?} forks from {latest:?}"
        );
        if history.len() > latest.len() {
            *latest = history;
        }
    }
}

fn decoded(contents: Bytes) -> History {
    match contents.is_empty() {
        true => History::new(),
        false => History::decoded(contents).expect("histories are stored whole"),
    }
}

async fn append(cluster: &Cluster, chronicle: &Chronicle) {
    let known = chronicle.acknowledged();
    let state = CoordinatedState::new(cluster.clone(), SETTINGS);
    let contents = state.clone().read().await.expect("the state is readable");
    let mut history = decoded(contents);
    history.push(chronicle.entry());
    cluster.town.wait_up_to(1.0).await.expect("time passes");
    match state.replace(history.encoded().into()).await {
        Ok(()) => chronicle.acknowledge(history, known),
        Err(fault) => {
            assert_eq!(fault, CONFLICT);
            chronicle.conflicts.set(chronicle.conflicts.get() + 1);
        }
    }
}

fn employ(cluster: &Cluster, chronicle: &Rc<Chronicle>, until: f64) -> Rc<Cell<usize>> {
    let working = Rc::new(Cell::new(4));
    (0..working.get()).for_each(|_| {
        let (cluster, chronicle) = (cluster.clone(), chronicle.clone());
        let working = working.clone();
        TaskId::detach(Box::pin(async move {
            while cluster.town.now() < until {
                append(&cluster, &chronicle).await;
                let rest = cluster.town.wait_up_to(4.0);
                rest.await.expect("time passes");
            }
            working.set(working.get() - 1);
        }));
    });
    working
}

fn check_histories(seed: u64, desks: usize) -> usize {
    let town = Town::founded(seed, Mood::Mischievous);
    let cluster = town.found_cluster(CONNECTION, desks);
    let chronicle = Rc::new(Chronicle::default());
    town.disturb(&cluster, UNREST);
    let working = employ(&cluster, &chronicle, UNREST);
    town.live_until(END);
    assert_eq!(working.get(), 0, "seed {seed} never finishes");
    assert!(chronicle.acknowledged() > 0, "seed {seed} writes nothing");
    let last = TaskId::detach(Box::pin({
        let (cluster, chronicle) = (cluster.clone(), chronicle.clone());
        async move {
            let state = CoordinatedState::new(cluster, SETTINGS);
            let contents = state.read().await.expect("the state is readable");
            let history = decoded(contents);
            assert!(history.starts_with(&chronicle.latest.borrow()));
            chronicle.entries.set(0);
        }
    }));
    town.live_until(2.0 * END);
    assert_eq!(chronicle.entries.get(), 0, "seed {seed} loses its state");
    last.cancel();
    chronicle.conflicts.get()
}

#[test]
fn acknowledged_writes_form_one_history_despite_crashes_and_reordering() {
    let conflicts = std::sync::atomic::AtomicUsize::new(0);
    for_each_seed(1..=300, |seed| {
        let desks = [1, 3, 5][seed as usize % 3];
        conflicts.fetch_add(
            check_histories(seed, desks),
            std::sync::atomic::Ordering::Relaxed,
        );
    });
    assert!(conflicts.into_inner() > 0);
}

#[test]
fn a_reader_learns_that_it_was_overtaken() {
    for_each_seed(1..=100, |seed| {
        let town = Town::founded(seed, Mood::Calm);
        let cluster = town.found_cluster(CONNECTION, 3);
        let finished = Rc::new(Cell::new(0));
        let steps = finished.clone();
        TaskId::detach(Box::pin(async move {
            let slow = CoordinatedState::new(cluster.clone(), SETTINGS);
            slow.clone().read().await.expect("the state is readable");
            let quick = CoordinatedState::new(cluster, SETTINGS);
            let overtake = async {
                quick.clone().read().await.expect("the state is readable");
                let value = Bytes::from_static(b"quick");
                quick.clone().replace(value).await
            };
            let (overtaken, conflict) = join(overtake, slow.clone().conflict()).await;
            assert_eq!((overtaken, conflict), (Ok(()), Ok(())));
            assert!(slow.highest_seen() >= quick.highest_seen());
            let late = slow.replace(Bytes::from_static(b"slow")).await;
            assert_eq!(late, Err(CONFLICT));
            steps.set(1);
        }));
        town.live_until(END);
        assert_eq!(finished.get(), 1, "seed {seed}");
    });
}

#[test]
fn the_first_write_reaches_every_coordinator_and_later_ones_need_a_majority() {
    for_each_seed(1..=50, |seed| {
        let town = Town::founded(seed, Mood::Calm);
        let cluster = town.found_cluster(CONNECTION, 3);
        let written = Rc::new(Cell::new(0));
        cluster.desks[0].crash();
        let (steps, scene) = (written.clone(), cluster.clone());
        TaskId::detach(Box::pin(async move {
            for value in [b"first", b"later"] {
                let state = CoordinatedState::new(scene.clone(), SETTINGS);
                state.clone().read().await.expect("the state is readable");
                let value = Bytes::from_static(value);
                state.replace(value).await.expect("nobody interferes");
                steps.set(steps.get() + 1);
                scene.desks[0].crash();
            }
        }));
        town.live_until(60.0);
        assert_eq!(written.get(), 0, "seed {seed}");
        cluster.desks[0].open();
        town.live_until(120.0);
        assert_eq!(written.get(), 2, "seed {seed}");
        assert_eq!(
            cluster.register(0).value,
            Some(Bytes::from_static(b"first"))
        );
    });
}

#[test]
fn any_deciding_set_of_replies_contains_the_last_acknowledged_write() {
    for_each_seed(1..=200, |seed| {
        let town = Town::founded(seed, Mood::Calm);
        let count = 1 + 2 * town.below(4) as usize;
        let majority = count / 2 + 1;
        let written = |number: u64| Register {
            promised: generation(number),
            written: generation(number),
            value: Some(Bytes::from(number.to_string())),
        };
        let acknowledged = 5;
        let mut replicas: Vec<Register> = (0..count)
            .map(|replica| match replica < majority {
                true => written(acknowledged),
                false => written(1 + town.below(acknowledged)),
            })
            .collect();
        (0..count).for_each(|_| {
            let (left, right) = (town.below(count as u64), town.below(count as u64));
            replicas.swap(left as usize, right as usize);
        });
        let decided = (1..=count)
            .filter_map(|replies| consensus(replicas[..replies].iter(), count))
            .collect::<Vec<_>>();
        assert_eq!(decided.len(), count - majority + 1);
        assert!(decided.iter().all(|best| *best == written(acknowledged)));
    });
}

fn generation(number: u64) -> Generation {
    Generation {
        number,
        ..Generation::ZERO
    }
}
