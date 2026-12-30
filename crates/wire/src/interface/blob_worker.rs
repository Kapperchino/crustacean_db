use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};

use crate::{
    address::RequestStream,
    codes,
    domain::Flag,
    endpoints,
    interface::common::{LocalityData, Void},
    reply::{ReplyPromise, Streamed},
    requests, table,
    uid::Uid,
};

table!(BlobWorkerInterface = 8358753 => {
    id: Uid,
    locality: LocalityData,
    wait_failure: RequestStream,
});

endpoints!(BlobWorkerInterface.wait_failure => {
    get_granule_files: 1,
    assign_range: 2,
    revoke_range: 3,
    get_granule_assignments: 4,
    stream_granule_status: 5,
    halt: 6,
    flush_granule: 7,
    get_minimum_version: 8,
});

table!(RevokeBlobRangeRequest = 4844288 => {
    range: KeyRange,
    manager_epoch: i64,
    manager_sequence: i64,
    dispose: Flag,
    reply: ReplyPromise<Void>,
});

codes!(AssignmentKind: u32 => {
    Normal = 0,
    Continue = 1,
});

table!(AssignBlobRangeRequest = 905381 => {
    range: KeyRange,
    manager_epoch: i64,
    manager_sequence: i64,
    kind: AssignmentKind,
    reply: ReplyPromise<Void>,
});

table!(MinimumBlobVersionReply = 6857512 => { version: Version });

table!(MinimumBlobVersionRequest = 4833278 => {
    read_version: Version,
    reply: ReplyPromise<MinimumBlobVersionReply>,
});

table!(GranuleStatusReply = 7563104 => {
    acknowledge: Option<Uid>,
    sequence: u16,
    range: KeyRange,
    split: Flag,
    write_hot_split: Flag,
    initial_split_too_big: Flag,
    continue_epoch: i64,
    continue_sequence: i64,
    granule: Uid,
    start_version: Version,
    blocked_version: Version,
    merge_candidate: Flag,
    original_epoch: i64,
    original_sequence: i64,
    proposed_split_key: Option<Bytes>,
});

table!(GranuleStatusStreamRequest = 2289677 => {
    manager_epoch: i64,
    reply: ReplyPromise<GranuleStatusReply>,
});

table!(HaltBlobWorkerRequest = 1985879 => {
    manager_epoch: i64,
    requester: Uid,
    reply: ReplyPromise<Void>,
});

table!(GranuleAssignment => { range: KeyRange, epoch: i64, sequence: i64 });

table!(GranuleAssignmentsReply = 9191718 => { assignments: Vec<GranuleAssignment> });

table!(GranuleAssignmentsRequest = 4121494 => {
    manager_epoch: i64,
    reply: ReplyPromise<GranuleAssignmentsReply>,
});

table!(FlushGranuleRequest = 5855784 => {
    manager_epoch: i64,
    range: KeyRange,
    flush_version: Version,
    compact_after: Flag,
    reply: ReplyPromise<Void>,
});

const STATUS_BYTES: usize = 176;

impl Streamed for GranuleStatusReply {
    fn acknowledgements(&self) -> Option<Uid> {
        self.acknowledge
    }

    fn sequence(&self) -> u16 {
        self.sequence
    }

    fn expected_bytes(&self) -> i64 {
        let range = self.range.begin().len() + self.range.end().len();
        let proposed = self.proposed_split_key.as_ref().map_or(0, Bytes::len);
        (STATUS_BYTES + range + proposed) as i64
    }
}

requests! {
    GranuleStatusStreamRequest -> GranuleStatusReply,
    RevokeBlobRangeRequest -> Void,
    AssignBlobRangeRequest -> Void,
    MinimumBlobVersionRequest -> MinimumBlobVersionReply,
    HaltBlobWorkerRequest -> Void,
    GranuleAssignmentsRequest -> GranuleAssignmentsReply,
    FlushGranuleRequest -> Void,
}
