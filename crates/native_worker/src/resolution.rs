use std::rc::Rc;

use crustacean_commit_proxy::{
    batch::effects::{Awareness, Tenancy},
    dispatch::{Dispatch, Handout, Reach, Resolvers},
};
use crustacean_core::{interval::Interval, key::KeyRange, version::Version};
use crustacean_native_network::{service::Place, station::NativeNetwork};
use crustacean_runtime::fault::Fault;
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::SpanContext,
        proxy::{CommitTransaction, MutationRecord},
        resolver::{ResolveBatchReply, ResolveBatchRequest, StateTransaction},
    },
    uid::Uid,
};

use crate::{
    commit::{Commit, is_metadata},
    insistence::{insist, unless_gone},
};

const MOST_TRANSACTIONS: usize = 32_768;

#[derive(Default)]
pub struct Docket {
    transactions: Vec<CommitTransaction>,
    changing: Vec<i32>,
}

pub struct Terms {
    pub previous: Version,
    pub version: Version,
    pub received: Version,
    pub debug_id: Option<Uid>,
    pub span: SpanContext,
}

pub struct Partition {
    pub dispatch: Dispatch,
    pub dockets: Vec<Docket>,
}

fn metadata_of(commit: &Commit, transaction: &CommitTransaction) -> Vec<MutationRecord> {
    let changes_metadata = commit.changes_metadata();
    let mutations = transaction.mutations.iter();
    mutations
        .filter(|mutation| changes_metadata && is_metadata(mutation))
        .cloned()
        .collect()
}

fn chosen(ranges: &[KeyRange], indexes: &[u32]) -> Vec<KeyRange> {
    let indexes = indexes.iter();
    indexes
        .map(|index| ranges[*index as usize].clone())
        .collect()
}

fn lock_awareness(commit: &Commit) -> Flag {
    match commit.awareness {
        Awareness::Aware => Flag::On,
        Awareness::Unaware => Flag::Off,
    }
}

impl Docket {
    fn add(&mut self, resolver: usize, commit: &Commit, handout: &Handout, tenancy: Tenancy) {
        let transaction = commit.transaction.borrow();
        let plain = CommitTransaction {
            read_conflicts: chosen(&transaction.read_conflicts, handout.reads),
            write_conflicts: chosen(&transaction.write_conflicts, handout.writes),
            mutations: Vec::new(),
            read_snapshot: transaction.read_snapshot,
            report_conflicting_keys: transaction.report_conflicting_keys,
            lock_aware: Flag::Off,
            span: None,
            tenants: None,
        };
        let changes_metadata = commit.changes_metadata();
        let position = self.transactions.len() as i32;
        self.changing.extend(changes_metadata.then_some(position));
        let is_told = changes_metadata && resolver == 0;
        self.transactions.push(match is_told {
            false => plain,
            true => CommitTransaction {
                mutations: metadata_of(commit, &transaction),
                lock_aware: lock_awareness(commit),
                span: Some(commit.span.clone()),
                tenants: match tenancy {
                    Tenancy::Lenient => None,
                    Tenancy::Required => Some(match commit.tenant {
                        None => commit.owners(),
                        Some(_) => Vec::new(),
                    }),
                },
                ..plain
            },
        });
    }

    pub async fn judged(
        self,
        network: NativeNetwork,
        resolver: Place,
        terms: Rc<Terms>,
    ) -> Result<Rc<ResolveBatchReply>, Fault> {
        let request = |reply| ResolveBatchRequest {
            previous_version: terms.previous,
            version: terms.version,
            last_received_version: terms.received,
            transactions: self.transactions.clone(),
            state_transactions: self.changing.clone(),
            reply,
            debug_id: terms.debug_id,
            written_tags: Vec::new(),
            span: terms.span.clone(),
        };
        let reply = unless_gone(insist(network, resolver, request).await).await?;
        Ok(Rc::new(expanded(reply)))
    }
}

fn expanded(reply: ResolveBatchReply) -> ResolveBatchReply {
    let whole = |change: StateTransaction| StateTransaction {
        mutations: change
            .mutations
            .iter()
            .map(MutationRecord::expanded)
            .collect(),
        ..change
    };
    let versions = reply.state_mutations.into_iter();
    ResolveBatchReply {
        state_mutations: versions
            .map(|changes| changes.into_iter().map(whole).collect())
            .collect(),
        ..reply
    }
}

impl Partition {
    pub fn of(
        commits: &[Commit],
        version: Version,
        resolvers: &Resolvers,
        count: usize,
        tenancy: Tenancy,
    ) -> Result<Self, Fault> {
        Some(commits.len())
            .filter(|commits| *commits <= MOST_TRANSACTIONS)
            .ok_or_else(|| Fault::violated("a batch fits its stamps"))?;
        let mut dispatch = Dispatch::to(resolvers);
        for (batch, commit) in (0..).zip(commits) {
            commit.stamp(version, batch);
            let reach = match commit.changes_metadata() {
                true => Reach::Everyone,
                false => Reach::Claimed,
            };
            if let (Reach::Everyone, Awareness::Unaware) = (reach, commit.awareness) {
                commit.respect_the_lock();
            }
            let transaction = commit.transaction.borrow();
            dispatch
                .add(
                    resolvers,
                    reach,
                    transaction.read_snapshot,
                    transaction.read_conflicts.iter().map(Interval::from),
                    transaction.write_conflicts.iter().map(Interval::from),
                )
                .map_err(Fault::genuine)?;
        }
        let dockets: Vec<Docket> = (0..count)
            .map(|resolver| {
                let mut docket = Docket::default();
                dispatch.handouts(resolver).for_each(|handout| {
                    let commit = &commits[handout.transaction];
                    docket.add(resolver, commit, &handout, tenancy);
                });
                docket
            })
            .collect();
        let changing: Vec<usize> = dockets.iter().map(|docket| docket.changing.len()).collect();
        let is_even = changing.windows(2).all(|pair| pair[0] == pair[1]);
        is_even
            .then_some(Self { dispatch, dockets })
            .ok_or_else(|| Fault::violated("every resolver hears of every state change"))
    }
}
