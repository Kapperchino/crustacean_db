use std::{cell::RefCell, ops::Range, rc::Rc};

use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_storage_server::{
    estate::{Deed, Layout, Tenancy},
    moving_in::{
        MoveId, Mover, Moves, Moving, MovingIn, Premises, Record, Registrar, cancel, holds,
    },
    moving_ranges::Touch,
    moving_updates::{Keeping, Loaded, UpdateStore, Updates},
    shard_fetch::{Occupancy, Phase},
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, pending, ready},
};

#[derive(Clone, Copy)]
struct Machine;

impl Host for Machine {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }
    fn spawn(&self, _task: LocalBoxFuture<'static, ()>) {}
    fn now(&self) -> f64 {
        0.0
    }
    fn priority(&self) -> Priority {
        Priority(0)
    }
    fn set_priority(&self, _priority: Priority) {}
    fn pause(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn pause_about(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn hand_over(&self, _priority: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        None
    }
    fn breathe(&self) -> Option<Operation<()>> {
        None
    }
    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        false
    }
    fn scrutinizes(&self) -> bool {
        false
    }
    fn uniform(&self) -> f64 {
        0.5
    }
    fn between(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn skewed(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn report(&self, _event: Event) {}
}

struct Store(RefCell<Updates<()>>);

impl UpdateStore for Store {
    type Host = Machine;
    type Contents = ();

    fn host(&self) -> &Machine {
        &Machine
    }
    fn updates(&self) -> &RefCell<Updates<()>> {
        &self.0
    }
    fn severity(&self) -> Severity {
        Severity::Info
    }
    fn keys(&self, _: &Range<Version>) -> KeyRange {
        KeyRange::everything()
    }
    fn read(&self, _: &KeyRange) -> Operation<Loaded<()>> {
        pending().boxed_local()
    }
}

type Log = Rc<RefCell<Vec<String>>>;

struct Noted(Log, &'static str);

impl Drop for Noted {
    fn drop(&mut self) {
        self.0.borrow_mut().push(self.1.into());
    }
}

fn moving(id: u64, movement: u64) -> Moving<(), Store> {
    let updates = Updates::since(Version(4), Keeping::InMemory);
    let record = Record::new(MoveId([id, 0]), [movement, 0], Version(4));
    Moving::new(record, Store(RefCell::new(updates)), 0.0)
}

fn mover(id: u64, movement: u64) -> Mover<(), Store> {
    MovingIn::begin(moving(id, movement), |_| Eventual::ready(()))
}

fn range(begin: &'static str, end: &'static str) -> KeyRange {
    KeyRange::new(begin.into(), end.into()).unwrap()
}

#[test]
fn a_released_shard_wakes_its_waiters_before_its_transfer_stops() {
    let log = Log::default();
    let mover = MovingIn::begin(moving(1, 7), |moving| {
        let held = Noted(log.clone(), "transfer");
        Eventual::launch(async move {
            let _held = (held, moving);
            pending::<Result<(), Fault>>().await
        })
    });
    for (awaited, name) in [
        (mover.moving().copied(), "copied"),
        (mover.moving().opened(), "opened"),
    ] {
        let log = log.clone();
        std::mem::forget(Eventual::launch(async move {
            awaited.await?;
            log.borrow_mut().push(name.into());
            Ok(())
        }));
    }
    drop(mover);
    assert_eq!(*log.borrow(), ["copied", "opened", "transfer"]);
}

#[test]
fn a_pending_move_starts_no_transfer() {
    let restored = moving(1, 7);
    restored.enter(Phase::Pending);
    let mover = MovingIn::begin(restored, |_| unreachable!());
    assert_eq!(mover.moving().phase(), Phase::Pending);
}

#[test]
fn moves_are_found_by_what_started_them() {
    let moves = Moves::default();
    [(1, 7), (2, 8), (3, 9)]
        .into_iter()
        .for_each(|(id, movement)| assert_eq!(moves.add(mover(id, movement)), Ok(())));
    assert!(moves.add(mover(2, 1)).is_err());
    let found = |movement, version| {
        let found = moves.started_by([movement, 0], Version(version));
        found.map(|mover| mover.moving().id())
    };
    assert_eq!(found(8, 4), Some(MoveId([2, 0])));
    assert_eq!(found(8, 5), None);
    moves.forget(MoveId([2, 0]));
    assert_eq!(found(8, 4), None);
    assert_eq!(moves.all().len(), 2);
    moves.clear();
    assert!(moves.all().is_empty());
}

#[test]
fn a_range_is_admitted_once_and_never_overlaps() {
    let moving = moving(1, 7);
    for range in [range("m", "p"), range("a", "c"), range("m", "p")] {
        assert_eq!(moving.admit(&range), Ok(()));
    }
    assert!(moving.admit(&range("b", "d")).is_err());
    assert_eq!(moving.record().ranges, [range("a", "c"), range("m", "p")]);
    let touched = |touch| moving.affected(touch).unwrap();
    assert_eq!(touched(Touch::Key(b"n")), Some(range("m", "p")));
    assert_eq!(touched(Touch::Key(b"d")), None);
    let (begin, end) = (&b"a"[..], &b"b"[..]);
    assert_eq!(touched(Touch::Clear { begin, end }), Some(range("a", "c")));
}

struct Office(Log);

impl Registrar for Office {
    type Checkpoint = ();
    type Store = Store;

    fn report_cancelled(&self, moving: &Moving<(), Store>) {
        let phase = moving.phase();
        self.0.borrow_mut().push(format!("cancel {phase:?}"));
    }
    fn log_record(&self, _: &Moving<(), Store>, phase: Phase) {
        self.0.borrow_mut().push(format!("record {phase:?}"));
    }
}

#[test]
fn a_move_is_cancelled_once_and_takes_no_more_updates() {
    let log = Log::default();
    let moving = moving(1, 7);
    let admits = || {
        let mut updates = moving.backlog().updates().borrow_mut();
        updates.admit(Version(5), || ()).is_some()
    };
    assert!(admits());
    cancel(&Office(log.clone()), &moving);
    cancel(&Office(log.clone()), &moving);
    assert!(!admits());
    assert_eq!(
        *log.borrow(),
        ["cancel Fetching", "record Cancelled", "cancel Cancelled"]
    );
}

#[test]
fn a_cancelled_move_is_held_until_its_shards_are_gone() {
    let ground: Premises<Machine, (), (), Store> = Premises::new(Machine);
    let mover = mover(1, 7);
    let moving = mover.moving().clone();
    let place = |tenancy| {
        let placed = ground.place(Layout::Physical, range("a", "c"), tenancy, Deed::default());
        assert_eq!(placed, Ok(()));
    };
    moving.admit(&range("a", "c")).unwrap();
    place(Tenancy::MovingIn(mover));
    assert_eq!(holds(&ground, &moving), Occupancy::Vacant);
    moving.enter(Phase::Cancelled);
    assert_eq!(holds(&ground, &moving), Occupancy::Held);
    place(Tenancy::Readable);
    assert_eq!(holds(&ground, &moving), Occupancy::Vacant);
}
