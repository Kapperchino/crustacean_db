use crate::{
    address::RequestStream,
    domain::Flag,
    interface::{
        common::{LocalityData, Void},
        proxy::Exclusion,
    },
    reply::ReplyPromise,
    requests, table,
    uid::Uid,
};

table!(streamed BlobManagerInterface = 369169 => {
    wait_failure: RequestStream,
    halt: RequestStream,
    halt_granules: RequestStream,
    check_exclusion_safety: RequestStream,
    get_blocked: RequestStream,
    locality: LocalityData,
    id: Uid,
    epoch: i64,
});

table!(HaltBlobManagerRequest = 4149140 => { requester: Uid, reply: ReplyPromise<Void> });

table!(HaltBlobGranulesRequest = 904267 => { requester: Uid, reply: ReplyPromise<Void> });

table!(BlobManagerExclusionSafetyReply = 8068627 => { safe: Flag });

table!(BlobManagerExclusionSafetyRequest = 1996387 => {
    exclusions: Vec<Exclusion>,
    reply: ReplyPromise<BlobManagerExclusionSafetyReply>,
});

table!(BlobManagerBlockedReply = 8078627 => { assignments: i64 });

table!(BlobManagerBlockedRequest = 1986387 => { reply: ReplyPromise<BlobManagerBlockedReply> });

table!(streamed BlobMigratorInterface = 869199 => {
    locality: LocalityData,
    id: Uid,
    halt: RequestStream,
    wait_failure: RequestStream,
});

table!(HaltBlobMigratorRequest = 4980139 => { requester: Uid, reply: ReplyPromise<Void> });

requests! {
    HaltBlobManagerRequest -> Void,
    HaltBlobGranulesRequest -> Void,
    BlobManagerExclusionSafetyRequest -> BlobManagerExclusionSafetyReply,
    BlobManagerBlockedRequest -> BlobManagerBlockedReply,
    HaltBlobMigratorRequest -> Void,
}
