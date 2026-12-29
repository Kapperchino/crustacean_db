use crate::{
    address::RequestStream,
    interface::common::{LocalityData, Void},
    reply::ReplyPromise,
    requests, table,
    uid::Uid,
};

table!(streamed ConsistencyScanInterface = 4983265 => {
    wait_failure: RequestStream,
    halt: RequestStream,
    locality: LocalityData,
    id: Uid,
});

table!(HaltConsistencyScanRequest = 2323417 => { requester: Uid, reply: ReplyPromise<Void> });

requests! {
    HaltConsistencyScanRequest -> Void,
}
