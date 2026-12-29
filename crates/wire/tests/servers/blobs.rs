use crustacean_core::version::Version;
use crustacean_wire::{
    domain::Flag,
    interface::{
        blob_worker::*,
        common::{AuthorizationToken, TenantInfo},
        feeds::VersionedMutations,
        granules::*,
    },
};

use crate::{support::*, values::*};

fn worker(index: usize) -> BlobWorkerInterface {
    BlobWorkerInterface {
        id: uid(100 + index as u64),
        locality: locality(index),
        wait_failure: stream(110 + index as u64),
    }
}

fn cipher(base: usize) -> GranuleCipherKey {
    GranuleCipherKey {
        domain: base as i64,
        id: base as u64 + 1,
        check_value: base as u32 + 2,
        salt: base as u64 + 3,
        key: numbered("cipher", base),
    }
}

fn file(index: usize) -> BlobFilePointer {
    let step = index as i64;
    BlobFilePointer {
        name: numbered("file", index),
        offset: 120 + step,
        length: 130 + step,
        full_length: 140 + step,
        version: Version(150 + step),
        cipher_keys: Some(GranuleCipherKeys {
            text: cipher(160 + 10 * index),
            header: cipher(200 + 10 * index),
            initialization_vector: numbered("vector", index),
        })
        .filter(|_| index != 1),
    }
}

fn chunk(index: usize) -> BlobGranuleChunk {
    BlobGranuleChunk {
        range: key_range(index),
        included_version: Version(240 + index as i64),
        snapshot_version: Version(250 + index as i64),
        snapshot_file: maybe(index, file(index)),
        delta_files: many(index, file),
        new_deltas: GranuleDeltas {
            mutations: many(index, |each| VersionedMutations {
                mutations: mutations(each),
                version: Version(260 + each as i64),
                known_committed: Version(270 + each as i64),
            }),
        },
        tenant_prefix: maybe(index, text("prefix")),
    }
}

fn tenant() -> TenantInfo {
    TenantInfo {
        id: 12,
        token: Some(AuthorizationToken {
            signed: text("token"),
        }),
    }
}

fn assignments(golden: &mut Golden) {
    golden.each("worker", worker);
    let loaded = worker(1);
    golden.answer(
        "worker_endpoints",
        endpoints([
            loaded.get_granule_files(),
            loaded.assign_range(),
            loaded.revoke_range(),
            loaded.get_granule_assignments(),
            loaded.stream_granule_status(),
            loaded.halt(),
            loaded.flush_granule(),
            loaded.get_minimum_version(),
        ]),
    );
    golden.message(
        "revoke",
        RevokeBlobRangeRequest {
            range: key_range(0),
            manager_epoch: 1,
            manager_sequence: 2,
            dispose: Flag::On,
            reply: reply(3),
        },
    );
    golden.message(
        "assign",
        AssignBlobRangeRequest {
            range: key_range(1),
            manager_epoch: 4,
            manager_sequence: 5,
            kind: AssignmentKind::Continue,
            reply: reply(6),
        },
    );
    golden.message(
        "get_minimum_version",
        MinimumBlobVersionRequest {
            read_version: Version(7),
            reply: reply(8),
        },
    );
    golden.answer(
        "minimum_version",
        MinimumBlobVersionReply {
            version: Version(9),
        },
    );
    golden.message(
        "stream_status",
        GranuleStatusStreamRequest {
            manager_epoch: 10,
            reply: reply(11),
        },
    );
    golden.each_answer("status", |size| GranuleStatusReply {
        acknowledge: maybe(size, uid(12)),
        sequence: 13,
        range: key_range(size),
        split: off_at(1, size),
        write_hot_split: on_at(1, size),
        initial_split_too_big: on_at(3, size),
        continue_epoch: 14,
        continue_sequence: 15,
        granule: uid(16),
        start_version: Version(17),
        blocked_version: Version(18),
        merge_candidate: on_at(0, size),
        original_epoch: 19,
        original_sequence: 20,
        proposed_split_key: maybe(size, text("split")),
    });
    golden.message(
        "halt",
        HaltBlobWorkerRequest {
            manager_epoch: 21,
            requester: uid(22),
            reply: reply(23),
        },
    );
    golden.message(
        "get_assignments",
        GranuleAssignmentsRequest {
            manager_epoch: 24,
            reply: reply(25),
        },
    );
    golden.each_answer("assignments", |size| GranuleAssignmentsReply {
        assignments: many(size, |index| GranuleAssignment {
            range: key_range(index),
            epoch: 26 + index as i64,
            sequence: 29 + index as i64,
        }),
    });
    golden.message(
        "flush",
        FlushGranuleRequest {
            manager_epoch: 32,
            range: key_range(0),
            flush_version: Version(33),
            compact_after: Flag::On,
            reply: reply(34),
        },
    );
}

fn granules(golden: &mut Golden) {
    golden.message(
        "get_files",
        BlobGranuleFileRequest {
            range: key_range(0),
            begin_version: Version(35),
            read_version: Version(36),
            can_collapse_begin: Flag::Off,
            tenant: tenant(),
            summarize: Flag::On,
            reply: reply(37),
        },
    );
    golden.each_answer("files", |size| BlobGranuleFileReply {
        chunks: many(size, chunk),
    });
    golden.each("get_locations", |size| BlobGranuleLocationsRequest {
        begin: text("begin"),
        end: maybe(size, text("end")),
        limit: 38,
        reverse: on_at(1, size),
        reply: reply(40),
        span: span(),
        tenant: tenant(),
        minimum_tenant_version: Version(39),
        only_granules: off_at(1, size),
    });
    golden.each_answer("locations", |size| BlobGranuleLocationsReply {
        granules: many(size, |index| GranuleOwner {
            range: key_range(index),
            worker: uid(41 + index as u64),
        }),
        workers: many(size, worker),
        more: Flag::On,
    });
}

#[test]
fn blobs() {
    let mut golden = Golden::load(
        "blobs/",
        "servers/blobs.txt",
        include_str!("recorded/blobs.txt"),
    );
    [assignments, granules]
        .iter()
        .for_each(|group| group(&mut golden));
    golden.finish();
}
