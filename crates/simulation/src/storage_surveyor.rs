use std::{ptr::NonNull, rc::Rc};

use crustacean_core::{key::KeyRange, version::Version};
use crustacean_storage_server::{
    arriving::Surveyor,
    estate::{Deed, Layout},
    moving_in::Registrar,
    moving_updates::Horizon,
    shard_assignment::Holding,
    shard_fetch::Phase,
};

use crate::{
    host::FlowHost,
    memory::Span,
    storage_acquisition::{FlowArriving, FlowUpdate, arrive},
    storage_estate::{FlowEstate, RawShard, layout},
    storage_moves::{FlowCheckpoint, FlowMoves, FlowMoving, FlowShelf},
};

#[repr(C)]
pub struct RawServer {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawHorizon {
    latest: i64,
    durable: i64,
}

unsafe extern "C-unwind" {
    fn crustacean_storage_server_id(server: *mut RawServer, id: *mut [u64; 2]);
    fn crustacean_storage_server_estate(server: *mut RawServer) -> *const FlowEstate;
    fn crustacean_storage_server_moves(server: *mut RawServer) -> *const FlowMoves;
    fn crustacean_storage_server_is_aware(server: *mut RawServer) -> i32;
    fn crustacean_storage_server_announce(server: *mut RawServer, shard: RawShard);
    fn crustacean_storage_server_offer(server: *mut RawServer, range: Span);
    fn crustacean_storage_server_horizon(server: *mut RawServer) -> RawHorizon;
    fn crustacean_storage_server_report_cancelled(
        server: *mut RawServer,
        moving: *const FlowMoving,
    );
    fn crustacean_storage_server_log_record(
        server: *mut RawServer,
        moving: *const FlowMoving,
        phase: u32,
    );
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct FlowSurveyor(NonNull<RawServer>);

impl FlowSurveyor {
    pub fn as_ptr(&self) -> *mut RawServer {
        self.0.as_ptr()
    }

    pub fn host(&self) -> FlowHost {
        let mut id = [0; 2];
        unsafe { crustacean_storage_server_id(self.as_ptr(), &mut id) };
        FlowHost { id }
    }

    pub fn estate(&self) -> &FlowEstate {
        unsafe { &*crustacean_storage_server_estate(self.as_ptr()) }
    }

    pub fn moves(&self) -> &FlowMoves {
        unsafe { &*crustacean_storage_server_moves(self.as_ptr()) }
    }

    pub fn horizon(&self) -> Horizon {
        let raw = unsafe { crustacean_storage_server_horizon(self.as_ptr()) };
        Horizon {
            latest: Version(raw.latest),
            durable: Version(raw.durable),
        }
    }
}

impl Surveyor for FlowSurveyor {
    type Contents = FlowUpdate;

    fn layout(&self) -> Layout {
        layout(unsafe { crustacean_storage_server_is_aware(self.as_ptr()) })
    }

    fn arrive(&self, range: KeyRange) -> Rc<FlowArriving> {
        arrive(*self, range)
    }

    fn announce(&self, range: &KeyRange, holding: Holding, deed: Deed) {
        let shard = RawShard::described(range, holding, deed);
        unsafe { crustacean_storage_server_announce(self.as_ptr(), shard) };
    }

    fn offer(&self, range: &KeyRange) {
        unsafe { crustacean_storage_server_offer(self.as_ptr(), range.into()) };
    }
}

impl Registrar for FlowSurveyor {
    type Checkpoint = FlowCheckpoint;
    type Store = FlowShelf;

    fn report_cancelled(&self, moving: &FlowMoving) {
        unsafe { crustacean_storage_server_report_cancelled(self.as_ptr(), moving) };
    }

    fn log_record(&self, moving: &FlowMoving, phase: Phase) {
        unsafe { crustacean_storage_server_log_record(self.as_ptr(), moving, phase as u32) };
    }
}
