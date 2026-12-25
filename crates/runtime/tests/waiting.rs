use std::{
    cell::{Cell, RefCell},
    ops::Range,
    rc::Rc,
};

use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    notified::Notified,
    permits::{Permit, Permits},
    priority::Priority,
    promise::Promised,
    tasks::TaskId,
    trigger::Watched,
};
use futures::{FutureExt, future::LocalBoxFuture};

const FIRST_WOKEN: [u64; 24] = [
    7, 9, 5, 12, 13, 3, 6, 0, 1, 15, 8, 4, 2, 10, 16, 11, 14, 17, 18, 21, 23, 20, 25, 19,
];
const WOKEN: usize = 3225;
const DIGEST: u64 = 1_373_255_652_641_562_882;

#[derive(Clone)]
struct Bench;

impl Host for Bench {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        TaskId::detach(task);
    }

    fn now(&self) -> f64 {
        0.0
    }

    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }

    fn set_priority(&self, _priority: Priority) {}

    fn pause(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        Promised::settled(Ok(())).boxed_local()
    }

    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }

    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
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

    fn uniform(&self) -> f64 {
        0.0
    }

    fn between(&self, range: Range<i64>) -> i64 {
        range.start
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        range.start
    }

    fn report(&self, _event: Event) {}
}

fn listen(signal: Promised<()>, ticket: u64, woken: &Rc<RefCell<Vec<u64>>>) {
    let woken = woken.clone();
    TaskId::detach(Box::pin(async move {
        signal.await.expect("the signal arrives");
        woken.borrow_mut().push(ticket);
    }));
}

#[test]
fn equal_versions_wake_in_the_order_of_the_standard_cpp_heap() {
    let notified = Notified::new(0_i64);
    let woken = Rc::default();
    let mut state = 7_u32;
    let mut tickets = 0_u64;
    (0..4000).for_each(|_| {
        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        let roll = i64::from(state >> 16);
        match roll % 5 {
            0 => notified.set(notified.get() + (roll / 5) % 3),
            _ => {
                let limit = notified.get() + 1 + (roll / 5) % 6;
                listen(notified.at_least(limit), tickets, &woken);
                tickets += 1;
            }
        }
    });
    let woken = woken.borrow();
    let digest = woken
        .iter()
        .fold(0xcbf2_9ce4_8422_2325_u64, |digest, ticket| {
            (digest ^ ticket).wrapping_mul(0x100_0000_01b3)
        });
    assert_eq!(woken[..FIRST_WOKEN.len()], FIRST_WOKEN);
    assert_eq!((woken.len(), digest), (WOKEN, DIGEST));
    assert_eq!(notified.waiting() + WOKEN, tickets as usize);
}

struct Holder {
    task: TaskId,
    held: Rc<Cell<Option<Permit<Bench>>>>,
}

impl Holder {
    fn taking(permits: &Rc<Permits<Bench>>, amount: i64) -> Self {
        let held = Rc::new(Cell::new(None));
        let (permits, slot) = (permits.clone(), held.clone());
        let task = TaskId::detach(Box::pin(async move {
            let permit = permits.take(amount, Priority::DEFAULT_YIELD).await;
            slot.set(permit.ok());
        }));
        Self { task, held }
    }

    fn release(&self) -> usize {
        self.held.take().into_iter().map(drop).count()
    }
}

#[test]
fn a_small_request_may_pass_a_queued_larger_one() {
    let permits = Permits::new(Bench, 3);
    let [first, second, third, fourth] =
        [2, 2, 1, 5].map(|amount| Holder::taking(&permits, amount));
    assert_eq!((permits.active(), permits.waiting()), (3, 2));
    assert_eq!(second.release(), 0, "the second holder waits its turn");
    assert_eq!(third.release(), 1);
    assert_eq!(first.release(), 1);
    assert_eq!(second.release(), 1);
    assert_eq!(
        fourth.release(),
        1,
        "an idle lock admits more than its total"
    );
    assert_eq!((permits.active(), permits.waiting()), (0, 0));
}

#[test]
fn a_cancelled_taker_leaves_the_line() {
    let permits = Permits::new(Bench, 1);
    let [first, second, third] = [1, 1, 1].map(|amount| Holder::taking(&permits, amount));
    second.task.cancel();
    assert_eq!((permits.active(), permits.waiting()), (1, 1));
    assert_eq!(first.release(), 1);
    assert_eq!((permits.active(), permits.waiting()), (1, 0));
    assert_eq!(third.release(), 1);
    assert_eq!(permits.active(), 0);
}

#[test]
fn only_real_changes_are_announced() {
    let watched = Watched::new(1);
    let change = watched.next_change();
    watched.set(1);
    assert_eq!(change.outcome(), None);
    watched.set(2);
    assert_eq!(change.outcome(), Some(Ok::<(), Fault>(())));
    assert_eq!((watched.get(), watched.next_change().outcome()), (2, None));
}
