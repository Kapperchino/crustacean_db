mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bench::Bench;
use crustacean_runtime::{assertion::asserting, fault::Fault, host::Operation, promise::Promised};
use crustacean_shard_teams::{
    roster::Pick,
    thinning::{Closing, Ground, Kind, Pace, Pressure, Stock, Surplus, Thinning, Watch, Wiggles},
    tracker::Answer,
};
use futures::{FutureExt, executor::block_on};

const PEACE: Pressure = Pressure {
    none_healthy: Answer::No,
    unhealthy: Answer::No,
    wiggling: Answer::No,
};

const MOVING: Pressure = Pressure {
    unhealthy: Answer::Yes,
    ..PEACE
};

const WIGGLING: Pressure = Pressure {
    wiggling: Answer::Yes,
    ..PEACE
};

const PACE: Pace = Pace {
    machine_delay: 60.0,
    server_delay: 30.0,
    calm_delay: 5.0,
    stall_check: 0.4,
    low_space_delay: 2.0,
    target_space: 0.3,
    redundancy: 0.5,
    desired_per_member: 2,
    yields_to_wiggle: Answer::No,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Act {
    Changed,
    Watched,
    Picked,
    Discarded(Surplus),
    Finished(Closing),
    Cleared,
}

struct Field {
    pressures: RefCell<VecDeque<Pressure>>,
    watches: RefCell<VecDeque<Watch>>,
    pivots: RefCell<VecDeque<f64>>,
    stock: Cell<Stock>,
    rounds: Cell<usize>,
    acts: RefCell<Vec<Act>>,
    failing: Cell<bool>,
}

impl Field {
    fn new(stock: Stock, rounds: usize) -> Rc<Self> {
        Rc::new(Self {
            pressures: RefCell::default(),
            watches: RefCell::default(),
            pivots: RefCell::default(),
            stock: Cell::new(stock),
            rounds: Cell::new(rounds),
            acts: RefCell::default(),
            failing: Cell::new(false),
        })
    }

    fn act(&self, act: Act) {
        self.acts.borrow_mut().push(act);
    }

    fn done() -> Operation<()> {
        Promised::settled(Ok(())).boxed_local()
    }
}

struct Plot(Rc<Field>);

impl Ground for Plot {
    fn pressure(&self) -> Pressure {
        let next = self.0.pressures.borrow_mut().pop_front();
        next.unwrap_or(PEACE)
    }

    fn pressure_change(&self) -> Operation<()> {
        self.0.act(Act::Changed);
        Field::done()
    }

    fn watch(&self) -> Watch {
        let next = self.0.watches.borrow_mut().pop_front();
        next.unwrap_or(Watch::Absent)
    }

    fn watch_change(&self) -> Operation<()> {
        self.0.act(Act::Watched);
        Field::done()
    }

    fn ready(&self) -> Operation<()> {
        Field::done()
    }

    fn subset_added(&self) -> Operation<()> {
        Field::done()
    }

    fn discarded_gone(&self) -> Operation<()> {
        let left = self.0.rounds.get().checked_sub(1);
        self.0.rounds.set(left.unwrap_or_default());
        let outcome = left.map(|_| ()).ok_or(Fault::CANCELLED);
        Promised::settled(outcome).boxed_local()
    }

    fn clear_discarded(&self) {
        self.0.act(Act::Cleared);
    }

    fn space_pivot(&self) -> f64 {
        let next = self.0.pivots.borrow_mut().pop_front();
        next.unwrap_or(1.0)
    }

    fn stock(&self, _kind: Kind) -> Stock {
        self.0.stock.get()
    }

    fn spare(&self, _kind: Kind) -> Option<Pick> {
        self.0.act(Act::Picked);
        Some(Pick {
            position: 1,
            count: 7,
        })
    }

    fn discard(&self, _kind: Kind, surplus: Surplus) {
        self.0.act(Act::Discarded(surplus));
        let stock = self.0.stock.get();
        self.0.stock.set(Stock {
            teams: stock.teams - 1,
            ..stock
        });
        assert!(!self.0.failing.get());
    }

    fn finished(&self, _kind: Kind, closing: Closing) {
        self.0.act(Act::Finished(closing));
    }
}

fn thinning(field: &Rc<Field>, pace: Pace) -> Thinning<Bench, Plot> {
    Thinning {
        host: Bench::seeded(1),
        ground: Plot(field.clone()),
        pace,
        primary: Answer::Yes,
    }
}

fn stock(healthy: usize, teams: usize) -> Stock {
    Stock {
        members: 3,
        healthy,
        teams,
    }
}

fn surplus(teams: usize) -> Act {
    Act::Discarded(Surplus {
        pick: Pick {
            position: 1,
            count: 7,
        },
        teams,
        desired: 6,
    })
}

fn kinds(host: &Bench) -> Vec<&'static std::ffi::CStr> {
    host.events
        .borrow()
        .iter()
        .map(|event| event.kind)
        .collect()
}

#[test]
fn a_quiet_cluster_is_calm_after_one_check() {
    let thinning = thinning(&Field::new(stock(3, 0), 0), PACE);
    block_on(thinning.calm(0.0, Wiggles::Awaited)).unwrap();
    assert_eq!(*thinning.host.pauses.borrow(), [0.4]);
    assert!(thinning.host.events.borrow().is_empty());
}

#[test]
fn an_extra_delay_asks_for_two_quiet_checks() {
    let thinning = thinning(&Field::new(stock(3, 0), 0), PACE);
    block_on(thinning.calm(5.0, Wiggles::Tolerated)).unwrap();
    assert_eq!(*thinning.host.pauses.borrow(), [0.4, 5.0, 0.4]);
}

#[test]
fn trouble_between_the_checks_starts_the_wait_again() {
    let field = Field::new(stock(3, 0), 0);
    field
        .pressures
        .replace([PEACE, PEACE, MOVING, MOVING].into());
    let thinning = thinning(&field, PACE);
    block_on(thinning.calm(5.0, Wiggles::Tolerated)).unwrap();
    assert_eq!(*thinning.host.pauses.borrow(), [0.4, 5.0, 0.4, 5.0, 0.4]);
    assert_eq!(*field.acts.borrow(), [Act::Changed]);
    assert_eq!(kinds(&thinning.host), [c"WaitUntilHealthyStalled"]);
}

#[test]
fn a_failed_removal_ends_the_remover_with_its_fault() {
    let field = Field::new(stock(3, 9), 5);
    field.failing.set(true);
    let thinning = thinning(&field, PACE);
    let outcome = block_on(asserting(thinning.thin(Kind::Machines)));
    assert_eq!(outcome, Err(Fault::INTERNAL));
    assert_eq!(*field.acts.borrow(), [Act::Picked, surplus(9)]);
}

#[test]
fn only_callers_that_ask_for_it_wait_for_a_wiggle() {
    assert_eq!(WIGGLING.remains(Wiggles::Tolerated), Answer::No);
    assert_eq!(WIGGLING.remains(Wiggles::Awaited), Answer::Yes);
    assert_eq!(MOVING.remains(Wiggles::Tolerated), Answer::Yes);
}

#[test]
fn machine_teams_are_removed_one_a_round_until_none_are_spare() {
    let field = Field::new(stock(3, 8), 4);
    let outcome = block_on(thinning(&field, PACE).thin(Kind::Machines));
    assert_eq!(outcome, Err(Fault::CANCELLED));
    let closing = Closing {
        desired: 6,
        healthy: 3,
        removed: 2,
    };
    assert_eq!(
        *field.acts.borrow(),
        [
            Act::Picked,
            surplus(8),
            Act::Picked,
            surplus(7),
            Act::Picked,
            Act::Finished(closing),
            Act::Picked,
        ]
    );
}

#[test]
fn nothing_is_picked_while_a_machine_is_unhealthy() {
    let field = Field::new(stock(2, 80), 3);
    let outcome = block_on(thinning(&field, PACE).thin(Kind::Machines));
    assert_eq!(outcome, Err(Fault::CANCELLED));
    assert_eq!(*field.acts.borrow(), []);
}

#[test]
fn server_teams_may_exceed_the_goal_by_the_tolerated_redundancy() {
    let field = Field::new(stock(3, 10), 3);
    let outcome = block_on(thinning(&field, PACE).thin(Kind::Servers));
    assert_eq!(outcome, Err(Fault::CANCELLED));
    let closing = Closing {
        desired: 6,
        healthy: 3,
        removed: 1,
    };
    assert_eq!(
        *field.acts.borrow(),
        [
            Act::Picked,
            surplus(10),
            Act::Picked,
            Act::Finished(closing),
            Act::Picked,
        ]
    );
}

#[test]
fn a_full_cluster_postpones_the_removal() {
    let field = Field::new(stock(3, 8), 1);
    field.pivots.replace([0.1].into());
    let thinning = thinning(&field, PACE);
    let outcome = block_on(thinning.thin(Kind::Machines));
    assert_eq!(outcome, Err(Fault::CANCELLED));
    assert_eq!(*field.acts.borrow(), []);
    let pauses = [60.0, 0.4, 5.0, 0.4, 2.0, 60.0, 0.4, 5.0, 0.4];
    assert_eq!(*thinning.host.pauses.borrow(), pauses);
    let expected = [c"MachineTeamRemoverDelayedForLowSpacePivot"];
    assert_eq!(kinds(&thinning.host), expected);
}

#[test]
fn server_teams_wait_for_the_wiggle_to_pause() {
    let field = Field::new(stock(3, 0), 0);
    field.watches.replace(
        [
            Watch::Running,
            Watch::Running,
            Watch::Running,
            Watch::Paused,
        ]
        .into(),
    );
    let pace = Pace {
        yields_to_wiggle: Answer::Yes,
        ..PACE
    };
    let thinning = thinning(&field, pace);
    let outcome = block_on(thinning.thin(Kind::Servers));
    assert_eq!(outcome, Err(Fault::CANCELLED));
    assert_eq!(*field.acts.borrow(), [Act::Watched, Act::Watched]);
    assert_eq!(*thinning.host.pauses.borrow(), [30.0]);
}

#[test]
fn discarded_teams_are_cleared_once_the_cluster_is_calm() {
    let field = Field::new(stock(3, 0), 0);
    field.pressures.replace([MOVING, MOVING].into());
    let thinning = thinning(&field, PACE);
    block_on(thinning.clear_discarded()).unwrap();
    assert_eq!(*field.acts.borrow(), [Act::Changed, Act::Cleared]);
    let expected = [c"WaitUntilHealthyStalled", c"DDRemovingBadServerTeams"];
    assert_eq!(kinds(&thinning.host), expected);
}
