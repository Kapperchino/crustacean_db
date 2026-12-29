use bytes::Bytes;
use crustacean_core::{key::KeyRange, protocol::Continuation};

use crate::{
    address::RequestStream,
    domain::Flag,
    identity::Wrapper,
    interface::{
        common::{KeyValue, ReadOptions, Rows, Void},
        log::StorageBytes,
        settings::StoreType,
    },
    reply::ReplyPromise,
    requests, table,
    uid::Uid,
};

const STRING: u32 = 13300811;

table!(ChildProcessInterface = 3491839 => { register: RequestStream });

table!(RegisterChildProcess = 3411838 => { interface: Bytes });

table!(RemoteStoreProcessInterface = 3491838 => {
    get_interface: RequestStream,
    open_store: RequestStream,
});

table!(RemoteStoreProcessRequest = 8382983 => {
    reply: ReplyPromise<RemoteStoreProcessInterface>,
});

table!(RemoteStoreInterface = 4929113 => {
    get_value: RequestStream,
    set: RequestStream,
    clear: RequestStream,
    commit: RequestStream,
    read_value_prefix: RequestStream,
    read_range: RequestStream,
    get_storage_bytes: RequestStream,
    get_error: RequestStream,
    on_closed: RequestStream,
    dispose: RequestStream,
    close: RequestStream,
    id: Uid,
});

table!(OpenRemoteStoreRequest = 5918682 => {
    store_type: StoreType,
    file_name: Bytes,
    log: Uid,
    memory_limit: i64,
    check_checksums: Flag,
    check_integrity: Flag,
    reply: ReplyPromise<RemoteStoreInterface>,
});

table!(StoredValue = Wrapper::Optional.around(STRING) => { value: Option<Bytes> });

table!(RemoteGetValueRequest = 1029439 => {
    key: Bytes,
    options: Option<ReadOptions>,
    reply: ReplyPromise<StoredValue>,
});

table!(RemoteSetRequest = 7283948 => { row: KeyValue, reply: ReplyPromise<Void> });

table!(RemoteClearRequest = 2838575 => { range: KeyRange, reply: ReplyPromise<Void> });

table!(RemoteCommitReply = 3958189 => { storage: StorageBytes });

table!(RemoteCommitRequest = 2985129 => {
    sequential: Flag,
    reply: ReplyPromise<RemoteCommitReply>,
});

table!(RemoteReadPrefixRequest = 1928374 => {
    key: Bytes,
    max_length: i32,
    options: Option<ReadOptions>,
    reply: ReplyPromise<StoredValue>,
});

table!(RemoteReadRangeReply = 6682449 => {
    rows: Rows,
    more: Continuation,
    read_through: Option<Bytes>,
    read_to_begin: Flag,
    read_through_end: Flag,
});

table!(RemoteReadRangeRequest = 5918394 => {
    range: KeyRange,
    row_limit: i32,
    byte_limit: i32,
    options: Option<ReadOptions>,
    reply: ReplyPromise<RemoteReadRangeReply>,
});

table!(RemoteStorageBytesRequest = 3512344 => { reply: ReplyPromise<StorageBytes> });

table!(RemoteErrorRequest = 3942891 => { reply: ReplyPromise<Void> });

table!(RemoteClosedRequest = 1923894 => { reply: ReplyPromise<Void> });

table!(RemoteDisposeRequest = 1235952 => {});

table!(RemoteCloseRequest = 13859172 => {});

requests! {
    RemoteStoreProcessRequest -> RemoteStoreProcessInterface,
    OpenRemoteStoreRequest -> RemoteStoreInterface,
    RemoteGetValueRequest -> StoredValue,
    RemoteSetRequest -> Void,
    RemoteClearRequest -> Void,
    RemoteCommitRequest -> RemoteCommitReply,
    RemoteReadPrefixRequest -> StoredValue,
    RemoteReadRangeRequest -> RemoteReadRangeReply,
    RemoteStorageBytesRequest -> StorageBytes,
    RemoteErrorRequest -> Void,
    RemoteClosedRequest -> Void,
}
