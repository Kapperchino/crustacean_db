use crustacean_core::protocol::Continuation;
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::{KeyValue, Rows},
        log::StorageBytes,
        remote_store::*,
        settings::{StoreKind, StoreType},
    },
};

use crate::{support::*, values::*};

fn storage_bytes(first: i64) -> StorageBytes {
    StorageBytes {
        free: first,
        total: first + 1,
        used: first + 2,
        available: first + 3,
    }
}

fn processes(golden: &mut Golden) {
    golden.message(
        "child",
        ChildProcessInterface {
            register: stream(1),
        },
    );
    golden.message(
        "register_child",
        RegisterChildProcess {
            interface: text("interface"),
        },
    );
    golden.answer(
        "process",
        RemoteStoreProcessInterface {
            get_interface: stream(2),
            open_store: stream(3),
        },
    );
    golden.message("get_process", RemoteStoreProcessRequest { reply: reply(4) });
    golden.message(
        "open",
        OpenRemoteStoreRequest {
            store_type: StoreType {
                kind: StoreKind::SsdBtreeV2,
            },
            file_name: text("storage.sqlite"),
            log: uid(5),
            memory_limit: 6,
            check_checksums: Flag::On,
            check_integrity: Flag::Off,
            reply: reply(7),
        },
    );
    golden.answer(
        "store",
        RemoteStoreInterface {
            get_value: stream(8),
            set: stream(9),
            clear: stream(10),
            commit: stream(11),
            read_value_prefix: stream(12),
            read_range: stream(13),
            get_storage_bytes: stream(14),
            get_error: stream(15),
            on_closed: stream(16),
            dispose: stream(17),
            close: stream(18),
            id: uid(19),
        },
    );
}

fn requests(golden: &mut Golden) {
    golden.each("get", |size| RemoteGetValueRequest {
        key: text("key"),
        options: maybe(size, options()),
        reply: reply(20),
    });
    golden.answer("absent", StoredValue { value: None });
    golden.answer(
        "present",
        StoredValue {
            value: Some(text("value")),
        },
    );
    golden.message(
        "set",
        RemoteSetRequest {
            row: KeyValue {
                key: text("key"),
                value: text("value"),
            },
            reply: reply(21),
        },
    );
    golden.message(
        "clear",
        RemoteClearRequest {
            range: key_range(0),
            reply: reply(22),
        },
    );
    golden.message(
        "commit",
        RemoteCommitRequest {
            sequential: Flag::On,
            reply: reply(23),
        },
    );
    golden.answer(
        "committed",
        RemoteCommitReply {
            storage: storage_bytes(24),
        },
    );
    golden.each("read_prefix", |size| RemoteReadPrefixRequest {
        key: text("key"),
        max_length: 28,
        options: maybe(size, options()),
        reply: reply(29),
    });
    golden.each("read_range", |size| RemoteReadRangeRequest {
        range: key_range(1),
        row_limit: 30,
        byte_limit: 31,
        options: maybe(size, options()),
        reply: reply(32),
    });
    golden.each_answer("range", |size| RemoteReadRangeReply {
        rows: Rows(rows(size)),
        more: Continuation::More,
        read_through: maybe(size, text("through")),
        read_to_begin: on_at(1, size),
        read_through_end: off_at(1, size),
    });
    golden.message(
        "get_storage_bytes",
        RemoteStorageBytesRequest { reply: reply(33) },
    );
    golden.answer("storage_bytes", storage_bytes(34));
    golden.message("get_error", RemoteErrorRequest { reply: reply(38) });
    golden.message("on_closed", RemoteClosedRequest { reply: reply(39) });
    golden.message("dispose", RemoteDisposeRequest {});
    golden.message("close", RemoteCloseRequest {});
}

#[test]
fn remote() {
    let mut golden = Golden::load(
        "remote/",
        "servers/remote.txt",
        include_str!("recorded/remote.txt"),
    );
    [processes, requests]
        .iter()
        .for_each(|group| group(&mut golden));
    golden.finish();
}
