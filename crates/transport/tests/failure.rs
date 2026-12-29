use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::address::Address;
use crustacean_runtime::{
    event::Event,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    tasks::TaskId,
};
use crustacean_transport::{
    failure::{Breach, Endpoint, Endurance, FailureMonitor},
    partings::Partings,
    station::Availability,
};
use crustacean_wire::uid::Uid;
use futures::future::LocalBoxFuture;

#[derive(Clone)]
struct Busy {
    bench: Bench,
    pressed: Rc<Cell<u32>>,
    asked: Rc<Cell<u32>>,
    checked: Rc<Cell<u32>>,
}

impl Busy {
    fn new() -> Self {
        Self {
            bench: Bench::new(Dice::seeded(7)),
            pressed: Rc::default(),
            asked: Rc::default(),
            checked: Rc::default(),
        }
    }

    fn kinds(&self) -> Vec<String> {
        let kind = |event: &Event| event.kind.to_string_lossy().into_owned();
        self.bench.events().iter().map(kind).collect()
    }
}

impl Host for Busy {
    fn setting(&self) -> Setting {
        self.bench.setting()
    }
    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        self.bench.spawn(task);
    }
    fn now(&self) -> f64 {
        self.bench.now()
    }
    fn priority(&self) -> Priority {
        self.bench.priority()
    }
    fn set_priority(&self, priority: Priority) {
        self.bench.set_priority(priority);
    }
    fn pause(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.bench.pause(seconds, priority)
    }
    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.bench.pause_about(seconds, priority)
    }
    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.bench.hand_over(priority)
    }
    fn give_way(&self, priority: Priority) -> Option<Operation<()>> {
        self.bench.give_way(priority)
    }
    fn breathe(&self) -> Option<Operation<()>> {
        self.bench.breathe()
    }
    fn is_pressed(&self, _priority: Priority) -> bool {
        self.asked.set(self.asked.get() + 1);
        let left = self.pressed.get();
        self.pressed.set(left.saturating_sub(1));
        left > 0
    }
    fn misbehaves(&self, site: Site, odds: Odds) -> bool {
        self.bench.misbehaves(site, odds)
    }
    fn scrutinizes(&self) -> bool {
        self.checked.set(self.checked.get() + 1);
        false
    }
    fn uniform(&self) -> f64 {
        self.bench.uniform()
    }
    fn between(&self, range: std::ops::Range<i64>) -> i64 {
        self.bench.between(range)
    }
    fn skewed(&self, range: std::ops::Range<i64>) -> i64 {
        self.bench.skewed(range)
    }
    fn report(&self, event: Event) {
        self.bench.report(event);
    }
}

fn address(text: &str) -> Address {
    text.parse().unwrap()
}

fn endpoint(place: &str, token: u64) -> Endpoint {
    Endpoint {
        address: address(place),
        token: Uid {
            first: token,
            second: 5,
        },
    }
}

fn monitor(host: &Busy) -> FailureMonitor<Busy> {
    FailureMonitor::new(host.clone(), address("1.1.1.1:1"), 1.0)
}

#[derive(Clone, Default)]
struct Order(Rc<RefCell<Vec<u32>>>);

impl Order {
    fn after<E: 'static>(
        &self,
        name: u32,
        work: impl Future<Output = Result<(), E>> + 'static,
    ) -> TaskId {
        let order = self.clone();
        TaskId::detach(Box::pin(async move {
            if work.await.is_ok() {
                order.0.borrow_mut().push(name);
            }
        }))
    }

    fn so_far(&self) -> Vec<u32> {
        self.0.borrow().clone()
    }
}

#[test]
fn unknown_addresses_are_failed_until_heard_of() {
    let host = Busy::new();
    let monitor = monitor(&host);
    let peer = endpoint("2.2.2.2:2", 9);
    assert_eq!(monitor.of_endpoint(peer), Availability::Failed);
    monitor.learn(peer.address, Availability::Available);
    monitor.learn(peer.address, Availability::Available);
    assert_eq!(monitor.of_endpoint(peer), Availability::Available);
    monitor.learn(peer.address, Availability::Failed);
    monitor.learn(peer.address, Availability::Failed);
    assert_eq!(monitor.of_endpoint(peer), Availability::Failed);
    assert_eq!(
        host.kinds(),
        ["NotifyAddressHealthy", "NotifyAddressFailed"]
    );
}

#[test]
fn waiters_are_answered_in_the_order_they_came() {
    let host = Busy::new();
    let monitor = monitor(&host);
    let (peer, order) = (endpoint("2.2.2.2:2", 9), Order::default());
    for name in 0..4 {
        order.after(name, monitor.clone().next_change(peer));
    }
    monitor.note_disconnect(peer.address);
    assert_eq!(order.so_far(), [0, 1, 2, 3]);
    assert_eq!(host.asked.get(), 4);
}

#[test]
fn a_pressed_host_answers_the_rest_after_one_pause() {
    let host = Busy::new();
    let monitor = monitor(&host);
    let (peer, order) = (endpoint("2.2.2.2:2", 9), Order::default());
    let tasks: Vec<TaskId> = (0..4)
        .map(|name| order.after(name, monitor.clone().next_change(peer)))
        .collect();
    host.pressed.set(1);
    monitor.note_disconnect(peer.address);
    assert_eq!(order.so_far(), []);
    tasks[2].cancel();
    host.bench.run_for(0.1);
    assert_eq!(order.so_far(), [0, 1, 3]);
    assert_eq!(host.asked.get(), 3);
}

#[test]
fn only_the_named_endpoint_breaks() {
    let host = Busy::new();
    let monitor = monitor(&host);
    let (broken, sound) = (endpoint("2.2.2.2:2", 9), endpoint("2.2.2.2:2", 10));
    monitor.learn(broken.address, Availability::Available);
    let order = Order::default();
    order.after(1, monitor.clone().until_disconnected(broken));
    order.after(2, monitor.clone().until_disconnected(sound));
    monitor.note_missing(broken);
    assert_eq!(order.so_far(), [1]);
    assert_eq!(monitor.breach(broken), Some(Breach::Missing));
    assert_eq!(monitor.of_endpoint(broken), Availability::Failed);
    assert_eq!(monitor.of_endpoint(sound), Availability::Available);
    order.after(3, monitor.clone().until_disconnected(broken));
    assert_eq!(order.so_far(), [1, 3]);
    assert_eq!(
        host.kinds(),
        [
            "NotifyAddressHealthy",
            "EndpointNotFound",
            "AlreadyDisconnected"
        ]
    );
}

#[test]
fn a_failure_counts_only_once_it_lasts() {
    let host = Busy::new();
    let monitor = monitor(&host);
    let peer = endpoint("2.2.2.2:2", 9);
    monitor.learn(peer.address, Availability::Available);
    let (order, endurance) = (
        Order::default(),
        Endurance {
            seconds: 4.0,
            slope: 0.0,
        },
    );
    order.after(1, monitor.clone().until_failed_for(peer, endurance));
    monitor.learn(peer.address, Availability::Failed);
    host.bench.run_for(3.0);
    monitor.learn(peer.address, Availability::Available);
    host.bench.run_for(3.0);
    monitor.learn(peer.address, Availability::Failed);
    host.bench.run_for(3.9);
    assert_eq!(order.so_far(), []);
    host.bench.run_for(0.2);
    assert_eq!(order.so_far(), [1]);
}

#[test]
fn closed_connections_are_forgotten_after_a_while() {
    let mut partings = Partings::remembered_for(30.0);
    let (first, second) = (address("1.1.1.1:1"), address("2.2.2.2:2"));
    partings.note(0.0, first);
    partings.note(10.0, first);
    partings.note(20.0, second);
    assert_eq!(partings.count(30.0, first), 2);
    assert_eq!(partings.count(30.5, first), 1);
    assert_eq!(partings.recent(30.5).keys().count(), 2);
    assert_eq!(partings.count(40.5, first), 0);
    let left: Vec<Address> = partings.recent(40.5).keys().copied().collect();
    assert_eq!(left, [second]);
}

#[test]
fn only_the_last_waiter_to_give_up_is_checked() {
    let host = Busy::new();
    let monitor = monitor(&host);
    let (peer, order) = (endpoint("2.2.2.2:2", 9), Order::default());
    let wait = |name| order.after(name, monitor.clone().next_change(peer));
    let (first, second) = (wait(1), wait(2));
    first.cancel();
    assert_eq!(host.checked.get(), 0);
    second.cancel();
    assert_eq!(host.checked.get(), 1);
    let answered = wait(3);
    monitor.note_disconnect(peer.address);
    answered.cancel();
    assert_eq!(host.checked.get(), 1);
    let resting = wait(4);
    host.pressed.set(1);
    monitor.note_disconnect(peer.address);
    resting.cancel();
    assert_eq!(host.checked.get(), 1);
}

#[test]
fn whoever_wakes_up_satisfied_registers_once_more_and_gives_up() {
    let host = Busy::new();
    let monitor = monitor(&host);
    let (peer, order) = (endpoint("2.2.2.2:2", 9), Order::default());
    order.after(1, monitor.clone().until(peer, Availability::Failed));
    assert_eq!(host.checked.get(), 0);
    order.after(2, monitor.clone().until(peer, Availability::Available));
    monitor.learn(peer.address, Availability::Available);
    assert_eq!(order.so_far(), [1, 2]);
    assert_eq!(host.checked.get(), 1);
}

#[test]
fn a_registration_given_up_late_is_not_the_last_if_others_followed() {
    let host = Busy::new();
    let monitor = monitor(&host);
    let (peer, order) = (endpoint("2.2.2.2:2", 9), Order::default());
    let watcher = monitor.clone();
    order.after(1, async move {
        watcher.clone().until(peer, Availability::Available).await?;
        watcher.next_change(peer).await
    });
    monitor.learn(peer.address, Availability::Available);
    assert_eq!(host.checked.get(), 0);
    monitor.note_disconnect(peer.address);
    assert_eq!(order.so_far(), [1]);
}
