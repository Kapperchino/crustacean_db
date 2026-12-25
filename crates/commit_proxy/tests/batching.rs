mod hall;

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_commit_proxy::{
    admission::{Admission, CommitQuery, Occupant, Quotas, Standing},
    batcher::{Limits, Position},
    batching::{Batch, BatchDesk, Lever, Rules, batch_commits},
    change::Change,
    proxy::{Meter, Proxy},
    scope::{Breach, Scope},
};
use crustacean_core::{error::ErrorCode, interval::Interval};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::Promise,
};
use fastrand::Rng;
use futures::FutureExt;
use hall::{Hall, Inbox, Ledger, Outcome, Slip};

const PREFIX: &[u8] = b"\0\0\0\0\0\0\0\x05";

#[derive(Clone, Copy)]
struct Order {
    number: usize,
    bytes: i64,
    position: Position,
    standing: Standing,
    occupant: Option<Occupant<'static>>,
    change: Change<'static>,
    range: (&'static [u8], &'static [u8]),
}

const ORDER: Order = Order {
    number: 0,
    bytes: 10,
    position: Position::Anywhere,
    standing: Standing::Bound,
    occupant: None,
    change: Change::Set {
        key: b"a",
        value: b"",
    },
    range: (b"a", b"b"),
};

struct Farewell {
    number: usize,
    farewells: Rc<RefCell<Vec<usize>>>,
}

impl Drop for Farewell {
    fn drop(&mut self) {
        self.farewells.borrow_mut().push(self.number);
    }
}

struct Request {
    order: Order,
    _farewell: Farewell,
}

type OrderSlip = Slip<Request, ()>;

impl CommitQuery for OrderSlip {
    fn bytes(&self) -> i64 {
        self.asked.order.bytes
    }

    fn position(&self) -> Position {
        self.asked.order.position
    }

    fn standing(&self) -> Standing {
        self.asked.order.standing
    }

    fn client(&self) -> Bytes {
        Bytes::from_static(b"1.2.3.4:5")
    }

    fn occupant(&self) -> Option<Occupant<'_>> {
        self.asked.order.occupant
    }

    fn breach(&self, scope: Scope<'_>) -> Option<Breach<'_>> {
        let (begin, end) = self.asked.order.range;
        let range = Interval::new(begin, end).expect("the keys are ordered");
        scope.breach([self.asked.order.change], [], [range])
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Sent {
    at: f64,
    orders: Vec<usize>,
    bytes: i64,
}

#[derive(Clone, Default)]
struct Office {
    inbox: Inbox<OrderSlip>,
    held: Rc<Cell<i64>>,
    lever: Rc<Cell<Option<Lever>>>,
    moved: Rc<RefCell<Promise<()>>>,
    welcomed: Rc<RefCell<Vec<usize>>>,
    batches: Rc<RefCell<Vec<Batch<OrderSlip>>>>,
    sent: Rc<RefCell<Vec<Sent>>>,
}

impl Office {
    fn move_lever(&self, lever: Lever) {
        let before = self.lever.replace(Some(lever)).unwrap_or(Lever::Resting);
        (before != lever)
            .then(|| self.moved.take())
            .into_iter()
            .for_each(|moved| moved.settle(Ok(())));
    }
}

impl BatchDesk for Hall<Office> {
    type Query = OrderSlip;

    fn next_commit(&self) -> Operation<OrderSlip> {
        self.desk.inbox.next()
    }

    fn batch_interval(&self) -> f64 {
        0.5
    }

    fn held_bytes(&self) -> i64 {
        self.desk.held.get()
    }

    fn hold(&self, bytes: i64) {
        self.desk.held.set(self.desk.held.get() + bytes);
    }

    fn welcome(&self, query: &OrderSlip) {
        self.desk
            .welcomed
            .borrow_mut()
            .push(query.asked.order.number);
    }

    fn lever(&self) -> Lever {
        self.desk.lever.get().unwrap_or(Lever::Resting)
    }

    fn lever_moved(&self) -> Operation<()> {
        self.desk.moved.borrow().promised().boxed_local()
    }

    fn reset_lever(&self) {
        self.desk.move_lever(Lever::Resting);
    }

    fn commit(&self, batch: Batch<OrderSlip>) {
        assert_eq!(self.lever(), Lever::Resting);
        let orders = batch.queries().iter().map(|query| query.asked.order.number);
        self.desk.sent.borrow_mut().push(Sent {
            at: self.host().now(),
            orders: orders.collect(),
            bytes: batch.bytes(),
        });
        self.desk.batches.borrow_mut().push(batch);
    }
}

const RULES: Rules = Rules {
    limits: Limits {
        transactions: 4,
        desired_bytes: 100,
        longest_transaction: 120,
        interval_from_idle: 0.125,
        trigger_delay: 0.25,
    },
    longest_interval: 2.0,
    admission: Admission {
        memory: 1000,
        warning: 50,
        quotas: Quotas::Enforced,
    },
};

struct Session {
    hall: Hall<Office>,
    ledger: Ledger<()>,
    farewells: Rc<RefCell<Vec<usize>>>,
}

impl Session {
    fn open(rules: Rules) -> Self {
        let hall: Hall<Office> = Hall::staffed();
        hall.adopt(batch_commits(hall.clone(), rules).boxed_local());
        hall.bench().step();
        Self {
            hall,
            ledger: Ledger::default(),
            farewells: Rc::default(),
        }
    }

    fn send(&self, order: Order) {
        let farewell = Farewell {
            number: order.number,
            farewells: self.farewells.clone(),
        };
        let request = Request {
            order,
            _farewell: farewell,
        };
        self.hall.desk.inbox.send(Slip::new(request, &self.ledger));
    }

    fn wait(&self) -> Vec<Sent> {
        while self.hall.desk.sent.borrow().is_empty() && self.hall.bench().step() {}
        self.sent()
    }

    fn sent(&self) -> Vec<Sent> {
        self.hall.desk.sent.take()
    }

    fn orders(&self) -> Vec<Vec<usize>> {
        self.sent().into_iter().map(|sent| sent.orders).collect()
    }
}

fn numbered(number: usize) -> Order {
    Order { number, ..ORDER }
}

#[test]
fn a_batch_leaves_some_time_after_the_last_one() {
    let session = Session::open(RULES);
    session.send(numbered(1));
    session.send(numbered(2));
    assert_eq!(session.sent(), []);
    let sent = |at, orders: &[usize]| Sent {
        at,
        orders: orders.to_vec(),
        bytes: 10 * orders.len() as i64,
    };
    assert_eq!(session.wait(), [sent(0.5, &[1, 2])]);
    assert_eq!(session.hall.desk.held.get(), 20);
    assert_eq!(session.hall.desk.welcomed.take(), [1, 2]);
    assert_eq!(session.hall.total(Meter::TransactionsReceived), 2);
    session.send(numbered(3));
    assert_eq!(session.wait(), [sent(1.0, &[3])]);
    let later = session.hall.bench().pause(1.0, Priority::DEFAULT_DELAY);
    session.hall.bench().step();
    assert_eq!(session.hall.bench().now(), 2.0);
    drop(later);
    session.send(numbered(4));
    assert_eq!(session.wait(), [sent(2.125, &[4])]);
}

#[test]
fn an_idle_proxy_still_sends_empty_batches() {
    let session = Session::open(RULES);
    session.hall.bench().step();
    session.hall.bench().step();
    let times: Vec<_> = session.sent().iter().map(|sent| sent.at).collect();
    assert_eq!(times, [2.5, 4.5]);
    let never = Rules {
        longest_interval: 0.0,
        ..RULES
    };
    let session = Session::open(never);
    assert!(!session.hall.bench().step());
}

#[test]
fn a_full_batch_leaves_at_once() {
    let session = Session::open(RULES);
    (1..=5).for_each(|number| session.send(numbered(number)));
    assert_eq!(session.orders(), [[1, 2, 3, 4]]);
    let large = |number| Order {
        bytes: 90,
        ..numbered(number)
    };
    session.send(large(6));
    session.send(large(7));
    assert_eq!(session.orders(), [vec![5, 6], vec![]][..1]);
    assert_eq!(session.wait()[0].orders, [7]);
}

#[test]
fn a_leading_or_too_large_transaction_starts_the_next_batch() {
    let session = Session::open(RULES);
    let first = Order {
        position: Position::First,
        ..numbered(1)
    };
    session.send(first);
    assert_eq!(session.sent(), []);
    session.send(numbered(2));
    session.send(Order { number: 3, ..first });
    assert_eq!(session.orders(), [[1, 2]]);
    session.send(Order {
        bytes: 115,
        ..numbered(4)
    });
    assert_eq!(session.orders(), [[3], [4]]);
}

#[test]
fn a_requested_commit_respects_the_delay_since_the_last_one() {
    let session = Session::open(RULES);
    let desk = &session.hall.desk;
    desk.move_lever(Lever::Pulled);
    assert_eq!(session.orders(), [Vec::<usize>::new()]);
    assert_eq!(desk.lever.get(), Some(Lever::Resting));
    desk.move_lever(Lever::Pulled);
    assert_eq!(session.sent(), []);
    session.hall.bench().step();
    assert_eq!(session.sent()[0].at, 0.75);
    assert_eq!(session.hall.failure(), None);
    desk.move_lever(Lever::Pulled);
    desk.move_lever(Lever::Resting);
    assert_eq!(session.hall.failure(), Some(ErrorCode::INTERNAL_ERROR));
}

#[test]
fn unwelcome_transactions_are_refused() {
    let session = Session::open(RULES);
    let resident = Some(Occupant {
        tenant: 5,
        prefix: PREFIX,
    });
    let inside = Change::Set {
        key: b"\0\0\0\0\0\0\0\x05a",
        value: b"",
    };
    let range: (&[u8], &[u8]) = (b"\0\0\0\0\0\0\0\x05a", b"\0\0\0\0\0\0\0\x05b");
    let good = Order {
        occupant: resident,
        change: inside,
        range,
        ..ORDER
    };
    let refused = |order| {
        session.send(order);
        (session.ledger.take(), session.hall.gazette())
    };
    session.hall.gazette();
    assert_eq!(refused(good), (vec![], vec![]));
    let outside = Order {
        change: ORDER.change,
        ..good
    };
    let illegal = || vec![Outcome::Refused(ErrorCode::ILLEGAL_TENANT_ACCESS)];
    let (outcome, events) = refused(outside);
    assert_eq!(outcome, illegal());
    assert_eq!(events.len(), 1);
    assert!(events[0].starts_with("anonymous TenantPrefixMismatch Tenant=5 Prefix="));
    let (outcome, events) = refused(Order {
        range: ORDER.range,
        ..good
    });
    assert_eq!(outcome, illegal());
    assert!(events[0].contains("TenantWriteConflictPrefixMismatch"));
    assert!(events[0].ends_with("BeginKey=a EndKey=b"));
    assert_eq!(session.hall.total(Meter::TransactionsRefused), 2);
    session.hall.books().over_quota.borrow_mut().insert(5);
    let quota = vec![Outcome::Refused(ErrorCode::STORAGE_QUOTA_EXCEEDED)];
    assert_eq!(refused(good), (quota, vec![]));
    assert_eq!(session.hall.total(Meter::TransactionsRefused), 2);
    let exempt = Order {
        standing: Standing::Exempt,
        ..good
    };
    assert_eq!(refused(exempt), (vec![], vec![]));
    let (outcome, events) = refused(Order { bytes: 60, ..ORDER });
    assert_eq!(outcome, []);
    assert_eq!(
        events,
        ["anonymous LargeTransaction Size=60 Client=1.2.3.4:5"]
    );
    session.hall.desk.held.set(995);
    let (outcome, events) = refused(ORDER);
    let limit = ErrorCode::COMMIT_PROXY_MEMORY_LIMIT_EXCEEDED;
    assert_eq!(outcome, [Outcome::Refused(limit)]);
    let kind = "anonymous ProxyCommitBatchMemoryThresholdExceeded";
    assert_eq!(events, [format!("{kind} MemBytesCount=995 MemLimit=1000")]);
    assert_eq!(session.hall.total(Meter::TransactionsRefused), 3);
}

#[test]
fn quotas_are_ignored_unless_they_are_enforced() {
    let admission = Admission {
        quotas: Quotas::Ignored,
        ..RULES.admission
    };
    let session = Session::open(Rules { admission, ..RULES });
    session.hall.books().over_quota.borrow_mut().insert(5);
    session.send(Order {
        occupant: Some(Occupant {
            tenant: 5,
            prefix: b"",
        }),
        ..ORDER
    });
    assert_eq!(session.ledger.take(), []);
}

#[test]
fn every_transaction_is_sent_in_order_refused_or_abandoned_exactly_once() {
    for seed in 0..1000 {
        let mut rng = Rng::with_seed(seed);
        let session = Session::open(RULES);
        let desk = session.hall.desk.clone();
        let count = rng.usize(0..40);
        let sizes: Vec<_> = (0..count).map(|_| rng.i64(1..120)).collect();
        for (number, bytes) in sizes.iter().enumerate() {
            match rng.usize(..4) {
                0 => desk.move_lever(Lever::Pulled),
                1 => {
                    session.hall.bench().step();
                }
                _ => {}
            }
            session.send(Order {
                bytes: *bytes,
                position: [Position::First, Position::Anywhere][rng.usize(..3).min(1)],
                ..numbered(number)
            });
        }
        assert_eq!(session.hall.failure(), None);
        let refused = session.ledger.take();
        assert!(
            refused
                .iter()
                .all(|outcome| matches!(outcome, Outcome::Refused(_)))
        );
        let sent = session.sent();
        let shipped: Vec<_> = sent.iter().flat_map(|sent| sent.orders.clone()).collect();
        let welcomed = desk.welcomed.take();
        assert!(welcomed.starts_with(&shipped));
        assert!(welcomed.is_sorted());
        assert_eq!(welcomed.len() + refused.len(), count);
        let held: i64 = welcomed.iter().map(|number| sizes[*number]).sum();
        assert_eq!(desk.held.get(), held);
        for batch in &sent {
            let bytes: i64 = batch.orders.iter().map(|number| sizes[*number]).sum();
            assert_eq!(batch.bytes, bytes);
            assert!(batch.orders.len() <= 4 && bytes <= 120);
        }
        session.hall.close();
        let left = welcomed.len() - shipped.len();
        assert_eq!(session.ledger.take(), vec![Outcome::Abandoned; left]);
        desk.batches.take();
        assert_eq!(session.ledger.take().len(), shipped.len());
    }
}

#[test]
fn an_unfinished_batch_is_dropped_from_its_end() {
    let session = Session::open(RULES);
    (1..=3).for_each(|number| session.send(numbered(number)));
    let failed = Fault::genuine(ErrorCode::BROKEN_PROMISE);
    session.hall.desk.inbox.close(failed.code);
    assert_eq!(session.hall.failure(), Some(failed.code));
    assert_eq!(session.ledger.take(), vec![Outcome::Abandoned; 3]);
    assert_eq!(session.farewells.take(), [3, 2, 1]);
}
