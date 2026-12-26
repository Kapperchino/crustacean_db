use std::cell::RefCell;

use bytes::Bytes;
use crustacean_core::address::Address;
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Host};
use crustacean_wire::uid::Uid;
use crustacean_worker::{
    copying::Copy,
    spawning::{Limits, Pace, Patience, Program, run},
    storage_versions::StorageVersions,
};
use futures::TryFutureExt;

use crate::{
    flow::RawCompletion,
    host::FlowHost,
    memory::Items,
    warden::RawAddress,
    worker::{RawText, RawUid, owned},
};

const HOST: FlowHost = FlowHost { id: [0; 2] };

#[repr(C)]
struct RawTerms {
    version: RawText,
    patience: f64,
    output: usize,
}

unsafe extern "C-unwind" {
    fn crustacean_spawning_terms() -> RawTerms;
}

thread_local! {
    static VERSIONS: RefCell<StorageVersions> = RefCell::default();
}

pub async fn copied(
    payload: Bytes,
    id: String,
    folder: String,
    role: String,
) -> Result<i32, Fault> {
    let terms = unsafe { crustacean_spawning_terms() };
    let copy = Copy {
        payload,
        id,
        folder,
        role,
        version: owned(&terms.version),
    };
    let limits = Limits {
        patience: Patience::Seconds(terms.patience),
        output: terms.output,
    };
    copy.made(&HOST, limits).await
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_spawning_copy(
    payload: Items<u8>,
    id: RawUid,
    folder: RawText,
    role: RawText,
    completion: RawCompletion,
) -> u64 {
    let id = Uid::from(id).to_string();
    let copying = copied(payload.into(), id, owned(&folder), owned(&role));
    completion.run(copying.map_ok(|code| code as u64))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_spawning_run(
    path: Items<u8>,
    words: Items<Items<u8>>,
    patience: f64,
    longest_delay: Option<&f64>,
    completion: RawCompletion,
) -> u64 {
    let words = unsafe { words.as_slice() };
    let program = Program {
        path: path.into(),
        words: words
            .iter()
            .map(|word| unsafe { word.to_bytes() })
            .collect(),
    };
    let limits = Limits {
        patience: match patience < 0.0 {
            true => Patience::Endless,
            false => Patience::Seconds(patience),
        },
        output: unsafe { crustacean_spawning_terms() }.output,
    };
    let pace = longest_delay.map_or(Pace::Blocking, |delay| Pace::Yielding {
        longest_delay: *delay,
    });
    completion.run(async move {
        let code = run(&HOST, &program, limits, pace).await?;
        Ok(code as u64)
    })
}

#[exported]
pub extern "C-unwind" fn crustacean_storage_versions_note_latest(
    address: RawAddress,
    server: RawUid,
    version: i64,
) {
    let address = Address::from(address);
    VERSIONS.with_borrow_mut(|versions| versions.of(address, server.into()).latest = version);
}

#[exported]
pub extern "C-unwind" fn crustacean_storage_versions_note_durable(
    address: RawAddress,
    server: RawUid,
    version: i64,
) {
    let address = Address::from(address);
    VERSIONS.with_borrow_mut(|versions| versions.of(address, server.into()).durable = version);
}

#[exported]
pub extern "C-unwind" fn crustacean_storage_versions_report(address: RawAddress) {
    let events = VERSIONS.with_borrow(|versions| versions.described(Address::from(address)));
    events.into_iter().for_each(|event| HOST.report(event));
}
