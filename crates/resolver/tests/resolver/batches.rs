use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_bench::{
    bench::Bench,
    dice::Dice,
    mailbox::{Mailbox, Reply},
};
use crustacean_core::{
    conflict::{Claims, Verdict},
    interval::Interval,
    key::KeyRange,
    version::Version,
};
use crustacean_resolver::{
    batch::{Batch, Draft, Drafted, Order, Reporting, Ruling, Size, Stage, Transaction},
    history::{Shards, StateRecord},
    logs::{LogId, LogLink},
    resolver::{Balancing, Meter, Metric, Resolver, Sabotage, Saboteur, Settings, Timing},
    sample::Sampling,
    senders::{Address, SenderId},
    split::{Split, SplitRequest},
};
use crustacean_runtime::{
    call::{Answer, Arrival},
    fault::Fault,
    host::{Host, Operation},
    tasks::TaskId,
};
use futures::channel::mpsc::{UnboundedSender, unbounded};

const WINDOW: i64 = 400;
const RECOVERED: i64 = 1_000;

struct Silent;

impl Meter for Silent {
    fn count(&self, _metric: Metric, _amount: i64) {}
    fn time(&self, _timing: Timing, _seconds: f64) {}
    fn depth(&self, _waiters: usize) {}
}

struct Honest;

impl Saboteur for Honest {
    fn is_active(&self) -> bool {
        false
    }

    fn strikes(&self, _sabotage: Sabotage) -> bool {
        false
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Outcome {
    verdicts: Vec<Verdict>,
    unseen: Vec<i64>,
}

#[derive(Debug)]
struct Attempt {
    read_version: i64,
    reads: Vec<KeyRange>,
    writes: Vec<KeyRange>,
}

impl Attempt {
    fn random(dice: &Dice, version: i64) -> Self {
        let ranges = || (0..dice.below(4)).map(|_| random_range(dice)).collect();
        Self {
            read_version: version - 1 - dice.below(WINDOW as u64 * 5 / 4) as i64,
            reads: ranges(),
            writes: ranges(),
        }
    }
}

fn random_range(dice: &Dice) -> KeyRange {
    let key = || Bytes::from(vec![b'a' + dice.below(20) as u8]);
    KeyRange::covering(key(), [key()])
}

#[derive(Debug)]
struct Proposal {
    order: Order,
    attempts: Vec<Attempt>,
    state_transactions: usize,
}

struct Request {
    proposal: Rc<Proposal>,
    received: Version,
    answer: Mailbox<Rc<Outcome>>,
}

struct Reported {
    outcome: Outcome,
}

impl Draft<i64> for Reported {
    type Reply = Outcome;

    fn include(&mut self, record: &StateRecord<i64>) {
        if record.transactions > 0 {
            self.outcome.unseen.push(record.state);
        }
    }

    fn logs(&self) -> Vec<LogId> {
        Vec::new()
    }

    fn link(&mut self, _link: LogLink) {}

    fn finish(self) -> Outcome {
        self.outcome
    }
}

impl Answer<Rc<Outcome>> for Request {
    fn send(self, reply: Rc<Outcome>) {
        self.answer.send(reply);
    }

    fn withhold(self) {
        self.answer.withhold();
    }
}

impl Batch for Request {
    type State = i64;
    type Draft = Reported;

    fn order(&self) -> Order {
        Order {
            received: self.received,
            ..self.proposal.order
        }
    }

    fn size(&self) -> Size {
        Size {
            transactions: self.proposal.attempts.len(),
            bytes: 0,
        }
    }

    fn asked_at(&self) -> f64 {
        0.0
    }

    fn transaction(&self, index: usize) -> Transaction<'_> {
        let attempt = &self.proposal.attempts[index];
        Transaction {
            claims: Claims {
                read_version: Version(attempt.read_version),
                reads: attempt.reads.iter().map(Interval::from).collect(),
                writes: attempt.writes.iter().map(Interval::from).collect(),
            },
            reporting: Reporting::Silent,
        }
    }

    fn unlock(&self) -> Option<Operation<()>> {
        None
    }

    fn mark(&self, _stage: Stage) {}

    fn draft(&self, rulings: &[Ruling]) -> Drafted<i64, Reported> {
        let transactions = self.proposal.state_transactions;
        Drafted {
            record: StateRecord {
                shards: Shards::Unchanged,
                transactions,
                bytes: transactions as i64 * 100,
                state: self.proposal.order.version.0,
            },
            mutations: transactions as i64,
            draft: Reported {
                outcome: Outcome {
                    verdicts: rulings
                        .iter()
                        .map(|ruling| ruling.verdict.clone())
                        .collect(),
                    unseen: Vec::new(),
                },
            },
        }
    }
}

struct Inboxes {
    batches: UnboundedSender<Result<Request, Fault>>,
    loads: UnboundedSender<Arrival<(), Mailbox<i64>>>,
    splits: UnboundedSender<Arrival<SplitRequest, Mailbox<Split>>>,
}

fn start(bench: &Bench, proxies: usize) -> Inboxes {
    let settings = Settings {
        proxies,
        window: WINDOW,
        state_limit: 250,
        rest: 0.0001,
        keys: KeyRange::everything(),
        sampling: Sampling {
            unit: 10,
            longest_key: 5_000,
        },
        balancing: Some(Balancing {
            cost_per_key: 100,
            memory: 1.0,
            interval: 0.1,
        }),
    };
    let resolver = Resolver::new(bench.clone(), Silent, Honest, settings);
    let (batches, batch_calls) = unbounded();
    let (loads, load_calls) = unbounded();
    let (splits, split_calls) = unbounded();
    TaskId::detach(Box::pin(async move {
        resolver
            .serve(batch_calls, load_calls, split_calls)
            .await
            .expect("resolving never fails");
    }));
    Inboxes {
        batches,
        loads,
        splits,
    }
}

fn proxy(index: u64) -> SenderId {
    SenderId::Proxy(Address {
        host: [0; 16],
        port: 1 + index as u16,
        flags: 0,
    })
}

struct Delivery {
    proposal: Rc<Proposal>,
    answer: Mailbox<Rc<Outcome>>,
}

impl Delivery {
    fn outcome(&self) -> Option<Rc<Outcome>> {
        self.answer.replies().iter().find_map(|reply| match reply {
            Reply::Sent(outcome) => Some(outcome.clone()),
            Reply::Withheld => None,
        })
    }
}

fn propose(dice: &Dice, proxies: u64) -> Vec<Delivery> {
    let recovery = Proposal {
        order: Order {
            sender: SenderId::Recovery,
            previous: Version(-1),
            version: Version(RECOVERED),
            received: Version(-1),
        },
        attempts: Vec::new(),
        state_transactions: 0,
    };
    let mut previous = RECOVERED;
    let busy = 60;
    let later: Vec<_> = (0..busy + 2 * proxies)
        .map(|index| {
            let version = previous + 1 + dice.below(30) as i64;
            let order = Order {
                sender: proxy(match index < busy {
                    true => dice.below(proxies),
                    false => index % proxies,
                }),
                previous: Version(std::mem::replace(&mut previous, version)),
                version: Version(version),
                received: Version(-1),
            };
            Proposal {
                order,
                attempts: (0..dice.below(6))
                    .map(|_| Attempt::random(dice, version))
                    .collect(),
                state_transactions: match index < busy && dice.one_in(3) {
                    true => 1,
                    false => 0,
                },
            }
        })
        .collect();
    [recovery]
        .into_iter()
        .chain(later)
        .map(|proposal| Delivery {
            proposal: Rc::new(proposal),
            answer: Mailbox::default(),
        })
        .collect()
}

fn received_by(deliveries: &[Delivery], sender: SenderId) -> Version {
    deliveries
        .iter()
        .filter(|delivery| delivery.proposal.order.sender == sender)
        .take_while(|delivery| delivery.outcome().is_some())
        .map(|delivery| delivery.proposal.order.version)
        .last()
        .unwrap_or(Version(-1))
}

#[derive(Default)]
struct Committed(RefCell<Vec<(i64, KeyRange)>>);

impl Committed {
    fn affects(&self, read: &KeyRange, after: i64, now: i64) -> bool {
        self.0.borrow().iter().any(|(version, write)| {
            let overlaps = read.begin().max(write.begin()) < read.end().min(write.end());
            let follows = read.is_empty()
                && *version < now
                && write.begin() < read.begin()
                && read.begin() <= write.end();
            *version > after && (overlaps || follows)
        })
    }

    fn judge(&self, attempt: &Attempt, version: i64) -> &'static str {
        let expired = attempt.read_version < version - WINDOW && !attempt.reads.is_empty();
        let conflicted = attempt
            .reads
            .iter()
            .any(|read| self.affects(read, attempt.read_version, version));
        match (expired, conflicted) {
            (true, _) => "too old",
            (false, true) => "conflict",
            (false, false) => {
                self.0
                    .borrow_mut()
                    .extend(attempt.writes.iter().map(|write| (version, write.clone())));
                "commit"
            }
        }
    }
}

fn name(verdict: &Verdict) -> &'static str {
    match verdict {
        Verdict::Commit => "commit",
        Verdict::Conflict(_) => "conflict",
        Verdict::TooOld => "too old",
    }
}

#[test]
fn every_batch_is_resolved_once_and_in_order() {
    for seed in 1..=400 {
        let dice = Dice::seeded(seed);
        let bench = Bench::new(dice.clone());
        let proxies = 1 + dice.below(4);
        let inboxes = start(&bench, proxies as usize);
        let deliveries = propose(&dice, proxies);
        let mut waiting: Vec<usize> = (0..deliveries.len()).collect();
        while !waiting.is_empty() {
            let near = dice.below(waiting.len().min(8) as u64) as usize;
            let chosen = match dice.one_in(4) {
                true => waiting[near],
                false => waiting.remove(near),
            };
            let delivery = &deliveries[chosen];
            let request = Request {
                proposal: delivery.proposal.clone(),
                received: received_by(&deliveries, delivery.proposal.order.sender)
                    .min(delivery.proposal.order.previous),
                answer: delivery.answer.clone(),
            };
            inboxes
                .batches
                .unbounded_send(Ok(request))
                .unwrap_or_else(|_| panic!("the resolver is listening"));
            bench.run_for(bench.uniform() * 0.01);
        }
        bench.run_for(1.0);

        let committed = Committed::default();
        for delivery in &deliveries {
            let order = delivery.proposal.order;
            let outcome = delivery.outcome().expect("every batch is answered");
            let expected: Vec<_> = delivery
                .proposal
                .attempts
                .iter()
                .map(|attempt| committed.judge(attempt, order.version.0))
                .collect();
            let verdicts: Vec<_> = outcome.verdicts.iter().map(name).collect();
            assert_eq!(
                verdicts, expected,
                "seed {seed} version {}",
                order.version.0
            );
            assert!(delivery.answer.replies().iter().all(|reply| match reply {
                Reply::Sent(repeated) => *repeated == outcome,
                Reply::Withheld => true,
            }));
        }
        for sender in (0..proxies).map(proxy) {
            let learned: Vec<i64> = deliveries
                .iter()
                .filter(|delivery| delivery.proposal.order.sender == sender)
                .filter_map(Delivery::outcome)
                .flat_map(|outcome| outcome.unseen.clone())
                .collect();
            let last = deliveries
                .iter()
                .rposition(|delivery| delivery.proposal.order.sender == sender);
            let foreign: Vec<i64> = deliveries[..last.unwrap_or_default()]
                .iter()
                .map(|delivery| &delivery.proposal)
                .filter(|proposal| proposal.state_transactions > 0)
                .filter(|proposal| proposal.order.sender != sender)
                .map(|proposal| proposal.order.version.0)
                .collect();
            assert_eq!(learned, foreign, "seed {seed}");
        }
    }
}

#[test]
fn load_follows_the_resolved_ranges() {
    let bench = Bench::new(Dice::seeded(2));
    let inboxes = start(&bench, 1);
    let write = KeyRange::new(Bytes::from_static(b"m"), Bytes::from_static(b"n"))
        .expect("the test range is ordered");
    let batch = |previous, version, sender| Request {
        proposal: Rc::new(Proposal {
            order: Order {
                sender,
                previous: Version(previous),
                version: Version(version),
                received: Version(-1),
            },
            attempts: vec![Attempt {
                read_version: version - 1,
                reads: Vec::new(),
                writes: vec![write.clone()],
            }],
            state_transactions: 0,
        }),
        received: Version(-1),
        answer: Mailbox::default(),
    };
    let send = |request| {
        inboxes
            .batches
            .unbounded_send(Ok(request))
            .unwrap_or_else(|_| panic!("the resolver is listening"));
    };
    let load = || {
        let answer = Mailbox::default();
        crustacean_bench::mailbox::post(&inboxes.loads, (), &answer);
        answer.replies()
    };
    send(batch(-1, RECOVERED, SenderId::Recovery));
    send(batch(RECOVERED, RECOVERED + 1, proxy(0)));
    assert_eq!(load(), [Reply::Sent(202)]);
    let answer = Mailbox::default();
    let request = SplitRequest {
        range: KeyRange::everything(),
        amount: 0,
        edge: crustacean_resolver::split::Edge::Back,
    };
    crustacean_bench::mailbox::post(&inboxes.splits, request, &answer);
    assert_eq!(
        answer.replies(),
        [Reply::Sent(Split {
            key: Bytes::from_static(b"\xff\xff\xff"),
            used: 0,
        })]
    );
    bench.run_for(1.5);
    assert_eq!(load(), [Reply::Sent(0)]);
}
