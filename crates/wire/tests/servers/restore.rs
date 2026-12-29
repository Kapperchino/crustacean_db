use crustacean_core::version::Version;
use crustacean_wire::{domain::Flag, interface::restore::*};

use crate::{support::*, values::*};

fn loader() -> RestoreLoaderInterface {
    RestoreLoaderInterface {
        node: RestoreNode {
            id: uid(100),
            role: RestoreRole::Loader,
        },
        heartbeat: stream(101),
        update_system_info: stream(102),
        load_file: stream(103),
        send_mutations: stream(104),
        begin_version_batch: stream(105),
        finish_version_batch: stream(106),
        collect_interfaces: stream(107),
        finish_restore: stream(108),
    }
}

fn applier(index: usize) -> RestoreApplierInterface {
    RestoreApplierInterface {
        node: RestoreNode {
            id: uid(110 + index as u64),
            role: RestoreRole::Applier,
        },
        heartbeat: stream(113),
        send_mutation_vector: stream(114),
        apply_to_database: stream(115),
        begin_version_batch: stream(116),
        collect_interfaces: stream(117),
        finish_restore: stream(118),
        update_rate: stream(119),
    }
}

fn asset() -> RestoreAsset {
    RestoreAsset {
        id: uid(130),
        begin_version: Version(131),
        end_version: Version(132),
        range: key_range(0),
        file_name: text("logs/one"),
        file_index: 133,
        partition: 134,
        offset: 135,
        length: 136,
        added_prefix: text("added"),
        removed_prefix: text("removed"),
        batch_index: 137,
    }
}

fn parameters(size: usize) -> LoadingParameters {
    LoadingParameters {
        is_range_file: Flag::On,
        url: text("file:///backup"),
        proxy: maybe(size, text("proxy:80")),
        range_version: maybe(size, Version(140)),
        block_size: 141,
        asset: asset(),
    }
}

fn recruiting(golden: &mut Golden) {
    golden.message(
        "worker",
        RestoreWorkerInterface {
            id: uid(1),
            heartbeat: stream(2),
            recruit_role: stream(3),
            terminate: stream(4),
        },
    );
    golden.message("simple", RestoreSimpleRequest { reply: reply(5) });
    golden.answer(
        "common",
        RestoreCommonReply {
            id: uid(6),
            is_duplicated: Flag::On,
        },
    );
    golden.message(
        "recruit",
        RecruitRestoreRoleRequest {
            controller: RestoreControllerInterface {
                node: RestoreNode {
                    id: uid(120),
                    role: RestoreRole::Controller,
                },
                samples: stream(121),
            },
            role: RestoreRole::Applier,
            node_index: 7,
            reply: reply(8),
        },
    );
    golden.answer(
        "neither_recruited",
        RecruitRestoreRoleReply {
            id: uid(9),
            role: RestoreRole::Invalid,
            loader: None,
            applier: None,
        },
    );
    golden.answer(
        "loader_recruited",
        RecruitRestoreRoleReply {
            id: uid(10),
            role: RestoreRole::Loader,
            loader: Some(loader()),
            applier: None,
        },
    );
    golden.answer(
        "applier_recruited",
        RecruitRestoreRoleReply {
            id: uid(11),
            role: RestoreRole::Applier,
            loader: None,
            applier: Some(applier(0)),
        },
    );
    golden.each("system_info", |size| RestoreSystemInfoRequest {
        information: RestoreSystemInfo {
            appliers: many(size, |index| KnownApplier {
                id: uid(12 + index as u64),
                interface: applier(index),
            }),
        },
        range_versions: many(size, |index| VersionedRange {
            range: key_range(index),
            version: Version(15 + index as i64),
        }),
        reply: reply(18),
    });
}

fn loading(golden: &mut Golden) {
    golden.each("samples", |size| RestoreSamplesRequest {
        id: uid(19),
        batch_index: 20,
        samples: many(size, |index| SampledMutation {
            key: numbered("sample", index),
            size: 21 + index as i64,
        }),
        reply: reply(24),
    });
    golden.each("load_file", |size| RestoreLoadFileRequest {
        batch_index: 25,
        parameters: parameters(size),
        reply: reply(26),
    });
    golden.each_answer("file_loaded", |size| RestoreLoadFileReply {
        parameters: parameters(size),
        is_duplicated: Flag::On,
    });
    golden.each("send_mutations", |size| RestoreSendMutationsRequest {
        batch_index: 27,
        appliers: many(size, |index| ApplierOfRange {
            begin: numbered("begin", index),
            applier: uid(28 + index as u64),
        }),
        use_range_file: Flag::On,
        reply: reply(31),
    });
    golden.each("mutations", |size| RestoreVersionedMutationsRequest {
        batch_index: 32,
        asset: asset(),
        message_index: Version(33),
        is_range_file: Flag::On,
        mutations: mutations(size)
            .into_iter()
            .enumerate()
            .map(|(index, mutation)| LoggedMutation {
                mutation,
                version: LogMessageVersion {
                    version: Version(34 + index as i64),
                    sub: 37 + index as u32,
                },
            })
            .collect(),
        reply: reply(40),
    });
    golden.message(
        "version_batch",
        RestoreVersionBatchRequest {
            batch_index: 41,
            reply: reply(42),
        },
    );
    golden.message(
        "finish",
        RestoreFinishRequest {
            terminate: Flag::On,
            reply: reply(43),
        },
    );
    golden.message(
        "update_rate",
        RestoreUpdateRateRequest {
            batch_index: 44,
            write_megabytes: 45.5,
            reply: reply(46),
        },
    );
    golden.answer(
        "rate_updated",
        RestoreUpdateRateReply {
            id: uid(47),
            remaining_megabytes: 48.5,
        },
    );
}

#[test]
fn restore() {
    let mut golden = Golden::load(
        "restore/",
        "servers/restore.txt",
        include_str!("recorded/restore.txt"),
    );
    [recruiting, loading]
        .iter()
        .for_each(|group| group(&mut golden));
    golden.finish();
}
