use std::rc::Rc;

use bytes::Bytes;
use crustacean_blob::{
    boundary::{Change, Mutation},
    updater::Cargo,
};
use crustacean_core::{interval::Interval, version::Version};
use crustacean_granules::{
    records::feed_key,
    worker::world::{Batch, Course, Feed, Summary},
};
use crustacean_native_client::feed::route::ReplyBuffer;
use crustacean_native_database::{
    database::NativeDatabase,
    feeds::{Current, Subject},
};
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_wire::{
    domain::Flag,
    interface::{feeds::VersionedMutations, proxy::MutationRecord},
};
use futures::{FutureExt, TryFutureExt};

const LEAST_REPLY_BYTES: i32 = 10_000;
const SET: u8 = 0;
const CLEAR_RANGE: u8 = 1;
const MUTATION_OVERHEAD: usize = 12;
const LAST_EPOCH_END: &[u8] = b"\xff\xff/globals/lastEpochEnd";

#[derive(Clone)]
pub struct NativeBatch(Rc<Vec<VersionedMutations>>);

fn change(mutation: &MutationRecord) -> Result<Change<'_>, Fault> {
    let (first, second) = (&mutation.first[..], &mutation.second[..]);
    match mutation.kind {
        SET => Ok(Change::Set {
            key: first,
            value: second,
        }),
        CLEAR_RANGE => Interval::new(first, second)
            .map(Change::clear)
            .map_err(Fault::genuine),
        _ => Err(Fault::violated("a feed holds sets and clears")),
    }
}

impl From<Vec<VersionedMutations>> for NativeBatch {
    fn from(batch: Vec<VersionedMutations>) -> Self {
        let expanded = batch.into_iter().map(|delta| {
            let mutations = delta.mutations.iter();
            VersionedMutations {
                mutations: mutations.map(MutationRecord::expanded).collect(),
                ..delta
            }
        });
        Self(Rc::new(expanded.collect()))
    }
}

fn total_bytes(mutation: &MutationRecord) -> usize {
    MUTATION_OVERHEAD + mutation.first.len() + mutation.second.len()
}

impl NativeBatch {
    pub fn delta(&self, place: usize) -> &VersionedMutations {
        &self.0[place]
    }
}

fn cargo(delta: &VersionedMutations) -> Cargo {
    match &delta.mutations[..] {
        [] => Cargo::Nothing,
        [only] if only.first == LAST_EPOCH_END => rollback(only),
        several => {
            let bytes = several.iter().map(total_bytes);
            Cargo::Changes(bytes.sum::<usize>() as u64)
        }
    }
}

fn rollback(mutation: &MutationRecord) -> Cargo {
    let version = mutation.second.first_chunk().copied().unwrap_or_default();
    Cargo::Rollback(Version(i64::from_le_bytes(version)))
}

impl Batch for NativeBatch {
    fn summaries(&self) -> Vec<Summary> {
        let deltas = self.0.iter();
        let summaries = deltas.map(|delta| Summary {
            version: delta.version,
            cargo: cargo(delta),
            logical_bytes: delta.expected_bytes(),
        });
        summaries.collect()
    }

    fn mutations(&self, place: usize) -> Result<Vec<Mutation<'_>>, Fault> {
        let delta = self.delta(place);
        let changes = delta.mutations.iter().map(change);
        let version = delta.version;
        changes
            .map(|change| change.map(|change| Mutation { version, change }))
            .collect()
    }
}

#[derive(Clone, PartialEq)]
pub struct NativeFeed {
    current: Current,
    reply_bytes: i32,
}

impl NativeFeed {
    pub fn new(database: &NativeDatabase, reply_bytes: i32) -> Self {
        Self {
            current: Current::new(database),
            reply_bytes,
        }
    }
}

impl Feed for NativeFeed {
    type Batch = NativeBatch;

    fn follow(&self, course: &Course, _prefix: Operation<Bytes>) -> Operation<()> {
        let subject = Subject {
            id: feed_key(course.granule),
            begin: course.since,
            end: course.until,
            range: course.range.clone(),
            buffer: ReplyBuffer {
                bytes: self.reply_bytes,
                smallest: LEAST_REPLY_BYTES,
            },
            popped_data: Flag::Off,
        };
        let pursuit = self.current.follow(subject);
        async move { pursuit.promised().await }.boxed_local()
    }

    fn next(&self) -> Operation<NativeBatch> {
        let next = self.current.next();
        next.map_ok(NativeBatch::from).boxed_local()
    }

    fn version(&self) -> Version {
        self.current.version()
    }

    fn popped(&self) -> Version {
        self.current.popped()
    }

    fn at_least(&self, version: Version) -> Operation<()> {
        self.current.reaches(version)
    }
}
