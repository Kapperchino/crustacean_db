use std::{ffi::c_void, rc::Rc};

use bytes::Bytes;
use crustacean_blob::container::Zstd;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_granules::{
    depot::Connection,
    fetching::{Remainder, Supply, fetch},
    rows::RowPage,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};

use crate::{
    blob_bureau::{FlowChunk, chunks_of},
    database::{FlowTransaction, RawTransaction},
    depot::FlowOpener,
    flow::{Outcome, RawCompletion},
    granule::{FlowZstd, RawRow},
    granule_restoring::explained,
    host::FlowHost,
    memory::{Items, Span},
};

type RawOutlet = c_void;

const NOWHERE: FlowHost = FlowHost { id: [0, 0] };

unsafe extern "C-unwind" {
    fn crustacean_granule_outlet_send(
        outlet: *mut RawOutlet,
        rows: Items<RawRow>,
        following: *const Items<u8>,
    );
    fn crustacean_granule_outlet_close(outlet: *mut RawOutlet, outcome: Outcome);
    fn crustacean_granule_outlet_drop(outlet: *mut RawOutlet);
    fn crustacean_transaction_read_at(transaction: *mut RawTransaction, version: i64);
}

struct OwnedOutlet(*mut RawOutlet);

impl Drop for OwnedOutlet {
    fn drop(&mut self) {
        unsafe { crustacean_granule_outlet_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowSupply {
    transaction: FlowTransaction,
    outlet: Rc<OwnedOutlet>,
}

impl Hosted for FlowSupply {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &NOWHERE
    }
}

impl Zstd for FlowSupply {
    fn compress(&self, plain: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        FlowZstd.compress(plain)
    }

    fn expand(&self, packed: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        FlowZstd.expand(packed)
    }
}

impl Supply for FlowSupply {
    type Transaction = FlowTransaction;
    type Chunk = FlowChunk;
    type Opener = FlowOpener;

    fn transaction(&self) -> &FlowTransaction {
        &self.transaction
    }

    fn chunks(&self, range: &KeyRange, version: Version) -> Operation<Vec<FlowChunk>> {
        chunks_of(&self.transaction, range, version)
    }

    fn read_at(&self, version: Version) {
        unsafe { crustacean_transaction_read_at(self.transaction.raw(), version.0) };
    }

    fn send(&self, rows: &RowPage, remainder: Remainder) {
        let rows: Vec<RawRow> = rows.iter().map(RawRow::from).collect();
        let following: Option<Items<u8>> = match &remainder {
            Remainder::Nothing => None,
            Remainder::After(key) => Some(key.as_ref().into()),
        };
        let following = following
            .as_ref()
            .map_or(std::ptr::null(), std::ptr::from_ref);
        unsafe {
            crustacean_granule_outlet_send(self.outlet.0, Items::from(&rows[..]), following);
        };
    }

    fn close(&self, fault: Fault) {
        unsafe { crustacean_granule_outlet_close(self.outlet.0, Outcome::from(fault)) };
    }

    fn explain(&self, fault: Fault) -> String {
        explained(fault)
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_granules_fetch(
    outlet: *mut RawOutlet,
    transaction: *mut RawTransaction,
    location: Items<u8>,
    range: Span,
    version: Version,
    completion: RawCompletion,
) -> u64 {
    let supply = FlowSupply {
        transaction: FlowTransaction::received(transaction),
        outlet: Rc::new(OwnedOutlet(outlet)),
    };
    let location: Bytes = unsafe { location.to_bytes() };
    let connection = (!location.is_empty())
        .then(|| Connection::at(FlowOpener, &location).ok())
        .flatten()
        .map(Rc::new);
    let range = unsafe { range.to_range() };
    completion.run(fetch(supply, connection, range, version))
}
