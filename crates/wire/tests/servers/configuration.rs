use crustacean_core::version::Version;
use crustacean_wire::{domain::Flag, interface::configuration::*};

use crate::support::*;

fn knob(index: usize) -> StoredKnob {
    StoredKnob {
        value: match index % 5 {
            0 => KnobValue::Int(100 + index as i32),
            1 => KnobValue::Double(100.5 + index as f64),
            2 => KnobValue::Long(1 << (40 + index)),
            3 => KnobValue::Bool(Flag::On),
            _ => KnobValue::Text(numbered("text", index)),
        },
    }
}

fn key(index: usize) -> KnobKey {
    KnobKey {
        class: maybe(index, numbered("class", index)),
        knob: numbered("knob", index),
    }
}

fn snapshot(size: usize, first: usize) -> Vec<SnapshotEntry> {
    many(size, |index| SnapshotEntry {
        key: key(index),
        value: knob(first + index),
    })
}

fn change(index: usize) -> KnobMutation {
    KnobMutation {
        key: key(index),
        value: Some(knob(4 + index)).filter(|_| index != 1),
    }
}

fn changes(size: usize) -> Vec<VersionedMutation> {
    many(size, |index| VersionedMutation {
        version: Version(200 + index as i64),
        mutation: change(index),
    })
}

fn annotations(size: usize) -> Vec<VersionedAnnotation> {
    many(size, |index| VersionedAnnotation {
        version: Version(210 + index as i64),
        annotation: CommitAnnotation {
            timestamp: 220.5 + index as f64,
            description: numbered("note", index),
        },
    })
}

const GENERATION: ConfigGeneration = ConfigGeneration {
    committed: Version(1),
    live: Version(2),
};

fn transactions(golden: &mut Golden) {
    golden.each("get_generation", |size| GenerationRequest {
        coordinators: 3,
        last_seen: maybe(size, Version(4)),
        reply: reply(5),
    });
    golden.answer(
        "generation",
        GenerationReply {
            generation: GENERATION,
        },
    );
    golden.each("get", |size| KnobRequest {
        coordinators: 6,
        generation: GENERATION,
        key: key(size),
        reply: reply(7),
    });
    golden.answer("nothing", KnobReply { value: None });
    (0..5).for_each(|index| {
        golden.answer(
            &format!("value/{index}"),
            KnobReply {
                value: Some(knob(index)),
            },
        );
    });
    golden.each("commit", |size| KnobCommitRequest {
        coordinators: 8,
        generation: GENERATION,
        mutations: many(size, change),
        annotation: CommitAnnotation {
            timestamp: 9.5,
            description: text("described"),
        },
        reply: reply(10),
    });
    golden.message(
        "get_classes",
        KnobClassesRequest {
            coordinators: 11,
            generation: GENERATION,
        },
    );
    golden.each_answer("classes", |size| KnobClassesReply {
        classes: many(size, |index| numbered("class", index)),
    });
    golden.each("get_knobs", |size| KnobNamesRequest {
        coordinators: 12,
        generation: GENERATION,
        class: maybe(size, text("class")),
        reply: reply(13),
    });
    golden.each_answer("knobs", |size| KnobNamesReply {
        names: many(size, |index| numbered("knob", index)),
    });
}

fn following(golden: &mut Golden) {
    golden.message(
        "get_snapshot_and_changes",
        SnapshotAndChangesRequest {
            reply: reply(15),
            most_recent: Version(14),
        },
    );
    golden.each_answer("snapshot_and_changes", |size| SnapshotAndChangesReply {
        version: Version(16),
        snapshot: snapshot(size, 0),
        changes: changes(size),
        annotations: annotations(size),
    });
    golden.message(
        "get_changes",
        ChangesRequest {
            last_seen: Version(17),
            most_recent: Version(18),
            reply: reply(19),
        },
    );
    golden.each_answer("changes", |size| ChangesReply {
        changes: changes(size),
        annotations: annotations(size),
    });
    golden.message(
        "compact",
        CompactRequest {
            version: Version(20),
            reply: reply(21),
        },
    );
    golden.each("roll_forward", |size| RollforwardRequest {
        rollback: maybe(size, Version(22)),
        last_known: Version(23),
        target: Version(24),
        mutations: changes(size),
        annotations: annotations(size),
        special_zero_quorum: Flag::On,
        reply: reply(25),
    });
    golden.message(
        "get_committed_version",
        CommittedVersionRequest { reply: reply(26) },
    );
    golden.answer(
        "committed_version",
        CommittedVersionReply {
            registered: Flag::On,
            last_compacted: Version(27),
            last_live: Version(28),
            last_committed: Version(29),
        },
    );
    golden.message(
        "lock",
        LockRequest {
            coordinators: 30,
            reply: reply(31),
        },
    );
}

fn broadcasting(golden: &mut Golden) {
    golden.each("broadcast_snapshot", |size| KnobSnapshotRequest {
        version: Version(32),
        snapshot: snapshot(size, 2),
        restart_delay: 33.5,
        reply: reply(34),
    });
    golden.answer("snapshot_received", KnobSnapshotReply {});
    golden.each("broadcast_changes", |size| KnobChangesRequest {
        most_recent: Version(35),
        changes: changes(size),
        restart_delay: 36.5,
        reply: reply(37),
    });
    golden.answer("changes_received", KnobChangesReply {});
    golden.message("get_registered", RegisteredRequest { reply: reply(38) });
    golden.answer(
        "registered",
        RegisteredReply {
            registered: Flag::On,
            last_seen: Version(39),
        },
    );
    golden.each("ready", |size| ReadyRequest {
        coordinators: 40,
        snapshot: snapshot(size, 3),
        snapshot_version: Version(41),
        live_version: Version(42),
        reply: reply(43),
    });
    golden.answer("readied", ReadyReply {});
}

#[test]
fn configuration() {
    let mut golden = Golden::load(
        "configuration/",
        "servers/configuration.txt",
        include_str!("recorded/configuration.txt"),
    );
    [transactions, following, broadcasting]
        .iter()
        .for_each(|group| group(&mut golden));
    golden.finish();
}
