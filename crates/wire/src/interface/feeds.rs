use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};

use crate::{
    domain::Flag,
    interface::{
        common::{ReadOptions, SpanContext, Void},
        proxy::MutationRecord,
    },
    reply::{ReplyPromise, Streamed},
    requests, table,
    uid::Uid,
};

table!(VersionedMutations => {
    mutations: Vec<MutationRecord>,
    version: Version,
    known_committed: Version,
});

table!(ChangeFeedStreamReply = 1783066 => {
    acknowledge: Option<Uid>,
    sequence: u16,
    mutations: Vec<VersionedMutations>,
    at_latest_version: Flag,
    minimum_stream_version: Version,
    popped_version: Version,
});

const REPLY_BYTES: usize = 80;
const BATCH_BYTES: usize = 32;
const MUTATION_BYTES: usize = 44;

impl VersionedMutations {
    pub fn expected_bytes(&self) -> usize {
        let mutations = self.mutations.iter();
        let mutations = mutations.map(|mutation| MUTATION_BYTES + mutation.expanded_bytes());
        BATCH_BYTES + mutations.sum::<usize>()
    }
}

impl Streamed for ChangeFeedStreamReply {
    fn acknowledgements(&self) -> Option<Uid> {
        self.acknowledge
    }

    fn sequence(&self) -> u16 {
        self.sequence
    }

    fn expected_bytes(&self) -> i64 {
        let batches = self.mutations.iter();
        let batches = batches.map(VersionedMutations::expected_bytes);
        (REPLY_BYTES + batches.sum::<usize>()) as i64
    }
}

table!(ChangeFeedStreamRequest = 6795746 => {
    feed: Bytes,
    begin: Version,
    end: Version,
    range: KeyRange,
    reply: ReplyPromise<ChangeFeedStreamReply>,
    span: SpanContext,
    reply_buffer_size: i32,
    can_read_popped: Flag,
    id: Uid,
    options: Option<ReadOptions>,
    encrypted: Flag,
});

table!(ChangeFeedPopRequest = 10726174 => {
    feed: Bytes,
    version: Version,
    range: KeyRange,
    reply: ReplyPromise<Void>,
});

table!(OverlappingChangeFeed => {
    feed: Bytes,
    range: KeyRange,
    empty_version: Version,
    stop_version: Version,
    metadata_version: Version,
});

table!(OverlappingChangeFeedsReply = 11815134 => {
    feeds: Vec<OverlappingChangeFeed>,
    metadata_version: Version,
});

table!(OverlappingChangeFeedsRequest = 7228462 => {
    range: KeyRange,
    minimum_version: Version,
    reply: ReplyPromise<OverlappingChangeFeedsReply>,
});

table!(ChangeFeedVersionUpdateReply = 4246160 => { version: Version });

table!(ChangeFeedVersionUpdateRequest = 6795746 => {
    minimum_version: Version,
    reply: ReplyPromise<ChangeFeedVersionUpdateReply>,
});

requests! {
    ChangeFeedStreamRequest -> ChangeFeedStreamReply,
    ChangeFeedPopRequest -> Void,
    OverlappingChangeFeedsRequest -> OverlappingChangeFeedsReply,
    ChangeFeedVersionUpdateRequest -> ChangeFeedVersionUpdateReply,
}
