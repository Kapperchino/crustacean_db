use bytes::Bytes;
use crustacean_backup::change::{Change, Kind};
use crustacean_console::desk::Feed;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_native_database::{
    database::NativeDatabase,
    feeds::{Following, Subject},
};
use crustacean_runtime::host::Operation;
use crustacean_wire::{
    domain::Flag,
    interface::{feeds::VersionedMutations, proxy::MutationRecord},
};
use futures::{FutureExt, TryFutureExt};

const EVERYTHING: &[u8] = b"\xff\xff";

#[derive(Clone)]
pub struct NativeFeed(Following);

impl NativeFeed {
    pub fn start(database: &NativeDatabase, id: &[u8], begin: Version, end: Version) -> Self {
        let subject = Subject {
            id: Bytes::copy_from_slice(id),
            begin,
            end,
            range: KeyRange::until_key(Bytes::from_static(EVERYTHING)),
            buffer: database.tuning().feeds.unlimited(),
            popped_data: Flag::On,
        };
        Self(Following::start(database, subject))
    }
}

fn shown(version: Version, mutation: &MutationRecord) -> String {
    let MutationRecord {
        kind,
        first,
        second,
    } = mutation.expanded();
    let change = Change {
        kind: Kind(kind),
        first,
        second,
    };
    format!("{} {change}\n", version.0)
}

fn lines(batches: Vec<VersionedMutations>) -> Bytes {
    let lines = batches.iter().flat_map(|batch| {
        let mutations = batch.mutations.iter();
        mutations.map(|mutation| shown(batch.version, mutation))
    });
    lines.collect::<String>().into()
}

impl Feed for NativeFeed {
    fn next(&self) -> Operation<Bytes> {
        self.0.next().map_ok(lines).boxed_local()
    }

    fn reaches(&self, version: Version) -> Operation<()> {
        self.0.reaches(version)
    }
}
