use std::rc::Rc;

use crustacean_core::{
    address::{Address, Ip},
    conflict::{Claims, Verdict},
    interval::Interval,
    key::KeyRange,
};
use crustacean_native_network::{
    service::{Asked, Caller},
    station::Native,
};
use crustacean_resolver::{
    batch::{Batch, Draft, Drafted, Order, Reporting, Ruling, Size, Stage, Transaction},
    history::{Shards, StateRecord},
    logs::{LogId, LogLink},
    resolver::{Meter, Metric, Sabotage, Saboteur, Timing},
    senders::{self, SenderId},
};
use crustacean_runtime::{
    call::Answer,
    host::{Host, Operation},
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        proxy::{CommitTransaction, MutationRecord},
        resolver::{
            ConflictingRanges, PreviousLogCommit, ResolveBatchReply, ResolveBatchRequest,
            StateTransaction,
        },
    },
};

use crate::counters::Counters;

const CONFLICT: u8 = 0;
const TOO_OLD: u8 = 1;
const COMMITTED: u8 = 3;
const TRANSACTION_BYTES: usize = 144;
const RANGE_BYTES: usize = 24;
const MUTATION_BYTES: usize = 44;
const FOUR: u8 = 4;

pub struct Loyal;

impl Saboteur for Loyal {
    fn is_active(&self) -> bool {
        false
    }

    fn strikes(&self, _sabotage: Sabotage) -> bool {
        false
    }
}

#[derive(Clone)]
pub struct Tally {
    pub host: Native,
    pub counters: Rc<Counters>,
}

impl Meter for Tally {
    fn count(&self, metric: Metric, amount: i64) {
        self.counters.add(self.host.now(), metric as usize, amount);
    }

    fn time(&self, _timing: Timing, _seconds: f64) {}

    fn depth(&self, _waiters: usize) {}
}

fn range_bytes(ranges: &[KeyRange]) -> usize {
    let texts = ranges
        .iter()
        .map(|range| range.begin().len() + range.end().len());
    ranges.len() * RANGE_BYTES + texts.sum::<usize>()
}

fn mutation_bytes(mutations: &[MutationRecord]) -> usize {
    let texts = mutations.iter().map(MutationRecord::expanded_bytes);
    mutations.len() * MUTATION_BYTES + texts.sum::<usize>()
}

fn transaction_bytes(transaction: &CommitTransaction) -> usize {
    TRANSACTION_BYTES
        + range_bytes(&transaction.read_conflicts)
        + range_bytes(&transaction.write_conflicts)
        + mutation_bytes(&transaction.mutations)
}

fn sender(
    Address {
        flags, ip, port, ..
    }: Address,
) -> SenderId {
    let host = match ip {
        Ip::Six(octets) => octets,
        Ip::Four(bits) => {
            let mut host = [0; 16];
            host[..4].copy_from_slice(&bits.to_le_bytes());
            host[15] = FOUR;
            host
        }
    };
    SenderId::Proxy(senders::Address { host, port, flags })
}

fn code(verdict: &Verdict) -> u8 {
    match verdict {
        Verdict::Commit => COMMITTED,
        Verdict::Conflict(_) => CONFLICT,
        Verdict::TooOld => TOO_OLD,
    }
}

fn conflicts(index: usize, ruling: &Ruling) -> Option<ConflictingRanges> {
    let reads = match &ruling.verdict {
        Verdict::Conflict(reads) => reads.as_slice(),
        Verdict::Commit | Verdict::TooOld => &[],
    };
    (ruling.reporting == Reporting::ConflictingReads).then(|| ConflictingRanges {
        transaction: index as i32,
        ranges: reads.iter().map(|read| *read as i32).collect(),
    })
}

pub type State = Vec<StateTransaction>;

pub struct ReplyDraft(ResolveBatchReply);

impl Draft<State> for ReplyDraft {
    type Reply = ResolveBatchReply;

    fn include(&mut self, record: &StateRecord<State>) {
        self.0.state_mutations.push(record.state.clone());
    }

    fn logs(&self) -> Vec<LogId> {
        Vec::new()
    }

    fn link(&mut self, link: LogLink) {
        self.0.previous_log_commits.push(PreviousLogCommit {
            log: link.log.0,
            version: link.previous,
        });
    }

    fn finish(self) -> ResolveBatchReply {
        self.0
    }
}

pub struct BatchCall {
    request: ResolveBatchRequest,
    caller: Caller<ResolveBatchReply>,
    sender: SenderId,
    asked_at: f64,
}

impl BatchCall {
    pub fn new(host: &Native, Asked { request, caller }: Asked<ResolveBatchRequest>) -> Self {
        let proxy = caller.place().map(|place| place.contact.primary);
        let is_recovery = request.previous_version.0 < 0;
        Self {
            sender: proxy
                .filter(|_| !is_recovery)
                .map_or(SenderId::Recovery, sender),
            asked_at: host.timer(),
            request,
            caller,
        }
    }
}

impl Answer<Rc<ResolveBatchReply>> for BatchCall {
    fn send(self, reply: Rc<ResolveBatchReply>) {
        self.caller.answer(Ok(ResolveBatchReply::clone(&reply)));
    }

    fn withhold(self) {
        self.caller.withhold();
    }
}

impl Batch for BatchCall {
    type State = State;
    type Draft = ReplyDraft;

    fn order(&self) -> Order {
        Order {
            sender: self.sender,
            previous: self.request.previous_version,
            version: self.request.version,
            received: self.request.last_received_version,
        }
    }

    fn size(&self) -> Size {
        let transactions = &self.request.transactions;
        let bytes: usize = transactions.iter().map(transaction_bytes).sum();
        Size {
            transactions: transactions.len(),
            bytes: bytes as i64,
        }
    }

    fn asked_at(&self) -> f64 {
        self.asked_at
    }

    fn transaction(&self, index: usize) -> Transaction<'_> {
        let transaction = &self.request.transactions[index];
        Transaction {
            claims: Claims {
                read_version: transaction.read_snapshot,
                reads: transaction
                    .read_conflicts
                    .iter()
                    .map(Interval::from)
                    .collect(),
                writes: transaction
                    .write_conflicts
                    .iter()
                    .map(Interval::from)
                    .collect(),
            },
            reporting: match transaction.report_conflicting_keys {
                Flag::On => Reporting::ConflictingReads,
                Flag::Off => Reporting::Silent,
            },
        }
    }

    fn unlock(&self) -> Option<Operation<()>> {
        None
    }

    fn mark(&self, _stage: Stage) {}

    fn draft(&self, rulings: &[Ruling]) -> Drafted<State, ReplyDraft> {
        let committed: Vec<u8> = rulings.iter().map(|ruling| code(&ruling.verdict)).collect();
        let places = self.request.state_transactions.iter();
        let chosen: Vec<usize> = places.map(|place| *place as usize).collect();
        let changing = || {
            chosen
                .iter()
                .map(|index| &self.request.transactions[*index])
        };
        let state: State = chosen
            .iter()
            .zip(changing())
            .map(|(index, transaction)| StateTransaction {
                committed: match committed[*index] {
                    COMMITTED => Flag::On,
                    _ => Flag::Off,
                },
                mutations: transaction.mutations.clone(),
                tenants: transaction.tenants.clone(),
            })
            .collect();
        let bytes: usize = changing()
            .map(|transaction| mutation_bytes(&transaction.mutations))
            .sum();
        let mutations: usize = changing()
            .map(|transaction| transaction.mutations.len())
            .sum();
        let conflicting = rulings.iter().enumerate();
        Drafted {
            record: StateRecord {
                shards: Shards::Unchanged,
                transactions: state.len(),
                bytes: bytes as i64,
                state,
            },
            mutations: mutations as i64,
            draft: ReplyDraft(ResolveBatchReply {
                committed,
                state_mutations: Vec::new(),
                debug_id: self.request.debug_id,
                conflicting_ranges: conflicting
                    .filter_map(|(index, ruling)| conflicts(index, ruling))
                    .collect(),
                private_mutations: Vec::new(),
                private_mutation_count: 0,
                previous_log_commits: Vec::new(),
                written_tags: self.request.written_tags.clone(),
            }),
        }
    }
}
