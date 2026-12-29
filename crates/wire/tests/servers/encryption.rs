use crustacean_core::error::ErrorCode;
use crustacean_wire::{domain::Flag, interface::encryption::*};

use crate::{support::*, values::*};

const KEYS_FETCH_FAILED: ErrorCode = ErrorCode(2707);
const KEY_NOT_FOUND: ErrorCode = ErrorCode(2702);

fn ciphers(size: usize) -> Vec<BaseCipherDetails> {
    many(size, |index| {
        let step = index as i64;
        BaseCipherDetails {
            domain: 100 + step,
            id: 110 + index as u64,
            key: numbered("cipher", index),
            check_value: 120 + index as u32,
            refresh_at: 130 + step,
            expire_at: 140 + step,
        }
    })
}

fn domains(size: usize) -> Vec<i64> {
    many(size, |index| 150 - 151 * index as i64)
}

fn blobs(size: usize) -> Vec<BlobMetadataDetails> {
    many(size, |index| BlobMetadataDetails {
        domain: 160 + index as i64,
        base: Some(numbered("base", index)).filter(|_| index != 1),
        partitions: many(index, |part| numbered("part", part)),
        refresh_at: 170.5 + index as f64,
        expire_at: 180.5 + index as f64,
    })
}

fn keys(size: usize) -> Vec<CipherKeyDetails> {
    many(size, |index| {
        let step = index as i64;
        CipherKeyDetails {
            domain: 190 + step,
            id: 200 + index as u64,
            key: numbered("key", index),
            check_value: 210 + index as u32,
            refresh_after_seconds: maybe(index, 220 + step),
            expire_after_seconds: maybe(2 - index, 230 + step),
        }
    })
}

fn proxy(golden: &mut Golden) {
    let proxy = encrypt_key_proxy(1);
    golden.answer(
        "proxy_endpoints",
        endpoints([
            proxy.halt(),
            proxy.get_keys_by_ids(),
            proxy.get_latest_keys(),
            proxy.get_latest_blob_metadata(),
            proxy.get_health(),
        ]),
    );
    golden.message(
        "halt",
        HaltEncryptKeyProxyRequest {
            requester: uid(1),
            reply: reply(2),
        },
    );
    golden.message("get_health", KeyManagementHealthRequest { reply: reply(3) });
    golden.answer(
        "health",
        KeyManagementHealth {
            can_connect_to_service: Flag::On,
            can_connect_to_proxy: Flag::Off,
            last_updated: 4.5,
        },
    );
    golden.each("get_by_ids", |size| BaseCipherKeysByIdsRequest {
        ciphers: many(size, |index| BaseCipherName {
            domain: 5 - 6 * index as i64,
            id: 7 + index as u64,
        }),
        debug_id: maybe(size, uid(8)),
        reply: reply(9),
    });
    golden.each_answer("by_ids", |size| BaseCipherKeysByIdsReply {
        keys: ciphers(size),
        hits: 10,
        error: maybe(size, KEYS_FETCH_FAILED),
    });
    golden.each("get_latest", |size| LatestBaseCipherKeysRequest {
        domains: domains(size),
        debug_id: maybe(size, uid(11)),
        reply: reply(12),
    });
    golden.each_answer("latest", |size| LatestBaseCipherKeysReply {
        keys: ciphers(size),
        hits: 13,
        error: maybe(size, KEY_NOT_FOUND),
    });
    golden.each("get_blob_metadata", |size| LatestBlobMetadataRequest {
        domains: domains(size),
        debug_id: maybe(size, uid(14)),
        reply: reply(15),
    });
    golden.each_answer("blob_metadata", |size| LatestBlobMetadataReply {
        details: blobs(size),
    });
}

fn connector(golden: &mut Golden) {
    let connector = KmsConnectorInterface {
        wait_failure: stream(16),
    };
    golden.message("connector", connector.clone());
    golden.answer(
        "connector_endpoints",
        endpoints([
            connector.look_up_by_ids(),
            connector.look_up_by_domains(),
            connector.get_blob_metadata(),
        ]),
    );
    golden.each("look_up_ids", |size| KmsKeysByIdsRequest {
        keys: many(size, |index| KmsKeyName {
            domain: maybe(index, 17 + index as i64),
            id: 18 + index as u64,
        }),
        debug_id: maybe(size, uid(19)),
        reply: reply(20),
    });
    golden.each_answer("ids_looked_up", |size| KmsKeysByIdsReply {
        keys: keys(size),
    });
    golden.each("look_up_domains", |size| KmsKeysByDomainsRequest {
        domains: domains(size),
        debug_id: maybe(size, uid(21)),
        reply: reply(22),
    });
    golden.each_answer("domains_looked_up", |size| KmsKeysByDomainsReply {
        keys: keys(size),
    });
    golden.each("look_up_blobs", |size| KmsBlobMetadataRequest {
        domains: domains(size),
        debug_id: maybe(size, uid(23)),
        reply: reply(24),
    });
    golden.each_answer("blobs_looked_up", |size| KmsBlobMetadataReply {
        details: blobs(size),
    });
}

#[test]
fn encryption() {
    let mut golden = Golden::load(
        "encryption/",
        "servers/encryption.txt",
        include_str!("recorded/encryption.txt"),
    );
    [proxy, connector]
        .iter()
        .for_each(|group| group(&mut golden));
    golden.finish();
}
