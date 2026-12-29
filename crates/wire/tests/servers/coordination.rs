use crustacean_wire::{
    address::NetworkAddress,
    domain::Flag,
    interface::{common::KeyValue, coordination::*},
};

use crate::{support::*, values::*};

fn generation(number: u64, owner: u64) -> UniqueGeneration {
    UniqueGeneration {
        number,
        owner: uid(owner),
    }
}

fn leader(base: u64) -> LeaderInfo {
    LeaderInfo {
        change_id: uid(base),
        serialized_info: text("serialized"),
        forward: Flag::On,
    }
}

fn samples(size: usize) -> ClientSamples {
    ClientSamples {
        count: 70 + size as i32,
        clients: many(size, |index| ClientSample {
            address: secure(index),
            trace_log_group: numbered("group", index),
        }),
    }
}

fn hostname(index: usize) -> Hostname {
    Hostname {
        host: format!("host{index}"),
        service: (4500 + index).to_string(),
        tls: on_at(1, index),
    }
}

fn coordinators(size: usize) -> Vec<NetworkAddress> {
    many(size, address)
}

#[test]
fn coordination() {
    let mut golden = Golden::load(
        "coordination/",
        "servers/coordination.txt",
        include_str!("recorded/coordination.txt"),
    );
    golden.message("generation", generation(5, 1));
    golden.message(
        "register_read",
        RegisterReadRequest {
            key: text("key"),
            generation: generation(5, 1),
            reply: reply(2),
        },
    );
    golden.each_answer("register_value", |size| RegisterReadReply {
        value: maybe(size, text("value")),
        written: generation(6, 3),
        promised: generation(7, 4),
    });
    golden.message(
        "register_write",
        RegisterWriteRequest {
            row: KeyValue {
                key: text("key"),
                value: text("value"),
            },
            generation: generation(8, 5),
            reply: reply(6),
        },
    );
    golden.answer("register_written", generation(9, 7));
    golden.message(
        "candidacy",
        CandidacyRequest {
            key: text("key"),
            candidate: leader(8),
            known_leader: uid(9),
            previous: uid(10),
            reply: reply(11),
        },
    );
    golden.each("election_result", |size| ElectionResultRequest {
        key: text("key"),
        coordinators: coordinators(size),
        known_leader: uid(12),
        reply: reply(13),
        hostnames: many(size, hostname),
    });
    golden.message(
        "heartbeat",
        HeartbeatRequest {
            key: text("key"),
            leader: leader(14),
            previous: uid(15),
            reply: reply(16),
        },
    );
    golden.answer(
        "heartbeat_seen",
        HeartbeatReply {
            is_leader: Flag::On,
        },
    );
    golden.message(
        "forward",
        ForwardRequest {
            key: text("key"),
            connection: text("description:id@127.0.0.1:4500"),
            reply: reply(17),
        },
    );
    golden.each("client_info", |size| ClientInfoRequest {
        clients: 18,
        issues: many(size, |index| IssueSamples {
            issue: numbered("issue", index),
            samples: samples(index),
        }),
        versions: many(size, |index| VersionSamples {
            version: ClientVersion {
                client: numbered("7.3.", index),
                source: numbered("source", index),
                protocol: numbered("protocol", index),
            },
            samples: samples(index + 1),
        }),
        protocols: many(size, |index| ProtocolSamples {
            protocol: numbered("maximum", index),
            samples: samples(3 - index),
        }),
        known_client_info: uid(19),
        reply: reply(20),
    });
    golden.each("encrypt_key_proxy", |size| EncryptKeyProxyInterface {
        locality: locality(size),
        id: uid(21),
        wait_failure: stream(22),
    });
    golden.finish();
}
