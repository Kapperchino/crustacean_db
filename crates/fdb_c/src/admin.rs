use std::{
    ffi::{c_int, c_void},
    sync::Arc,
};

use crustacean_native_database::{
    database::NativeDatabase,
    errands::{self, Restart},
    freshness::Common,
    protocol::server_protocol,
    steward,
};
use crustacean_wire::{domain::Flag, greeting::ProtocolVersion, uid::Uid};
use futures::{FutureExt, TryFutureExt, future::ready};

use crate::{
    convert::bytes,
    database::FdbDatabase,
    errors::SNAPSHOT_IDENTIFIER_INVALID,
    future::{FdbFuture, Value, launch, ready as settled},
    network,
};

const UID_LENGTH: usize = 32;
const HALF: usize = 16;

fn identity(text: &[u8]) -> Option<Uid> {
    let text = std::str::from_utf8(text).ok()?;
    let is_whole = text.len() == UID_LENGTH && text.bytes().all(|byte| byte.is_ascii_hexdigit());
    let half = |range| u64::from_str_radix(&text[range], HALF as u32).ok();
    is_whole.then_some(())?;
    Some(Uid {
        first: half(0..HALF)?,
        second: half(HALF..UID_LENGTH)?,
    })
}

pub unsafe extern "C" fn fdb_database_reboot_worker(
    database: *mut FdbDatabase,
    address: *const u8,
    len: c_int,
    check: c_int,
    duration: c_int,
) -> *mut FdbFuture {
    let address = unsafe { bytes(address, len) };
    let restart = Restart {
        check: Flag::from(check != 0),
        seconds: duration as u32,
    };
    let FdbDatabase(hall) = unsafe { &*database };
    launch(hall, move |hall| {
        hall.ask(|database: &NativeDatabase| {
            let database = database.clone();
            async move { errands::reboot(database, &address, restart).await }
                .map_ok(|is_sent| Value::Int64(i64::from(is_sent)))
                .boxed_local()
        })
    })
}

pub unsafe extern "C" fn fdb_database_force_recovery_with_data_loss(
    database: *mut FdbDatabase,
    datacenter: *const u8,
    len: c_int,
) -> *mut FdbFuture {
    let datacenter = unsafe { bytes(datacenter, len) };
    let FdbDatabase(hall) = unsafe { &*database };
    launch(hall, move |hall| {
        hall.ask(|database: &NativeDatabase| {
            steward::recover_into(database.clone(), datacenter)
                .map_ok(|()| Value::Nothing)
                .boxed_local()
        })
    })
}

pub unsafe extern "C" fn fdb_database_create_snapshot(
    database: *mut FdbDatabase,
    uid: *const u8,
    uid_len: c_int,
    command: *const u8,
    command_len: c_int,
) -> *mut FdbFuture {
    let (uid, command) = unsafe { (bytes(uid, uid_len), bytes(command, command_len)) };
    let FdbDatabase(hall) = unsafe { &*database };
    match identity(&uid) {
        None => settled(Err(SNAPSHOT_IDENTIFIER_INVALID)),
        Some(id) => launch(hall, move |hall| {
            hall.ask(|database: &NativeDatabase| {
                errands::snapshot(database.clone(), id, command)
                    .map_ok(|()| Value::Nothing)
                    .boxed_local()
            })
        }),
    }
}

pub extern "C" fn fdb_database_get_main_thread_busyness(_: *mut FdbDatabase) -> f64 {
    network::busyness()
}

pub unsafe extern "C" fn fdb_database_get_server_protocol(
    database: *mut FdbDatabase,
    expected: u64,
) -> *mut FdbFuture {
    let FdbDatabase(hall) = unsafe { &*database };
    launch(hall, move |hall| {
        hall.ask(|database: &NativeDatabase| {
            server_protocol(database.clone(), Some(expected).filter(|known| *known != 0))
                .map_ok(|version| Value::Uint64(ProtocolVersion(version).for_objects().0))
                .boxed_local()
        })
    })
}

#[repr(C)]
pub struct CommonState {
    protocol: u64,
    release: unsafe extern "C" fn(*mut c_void),
    memory: Arc<Common>,
}

unsafe extern "C" fn release(state: *mut c_void) {
    drop(unsafe { Arc::from_raw(state.cast::<CommonState>()) });
}

impl CommonState {
    fn held(memory: Arc<Common>) -> &'static Self {
        let state = Arc::new(Self {
            protocol: network::protocol().0,
            release,
            memory,
        });
        unsafe { &*Arc::into_raw(state) }
    }
}

pub unsafe extern "C" fn fdb_database_create_shared_state(
    database: *mut FdbDatabase,
) -> *mut FdbFuture {
    let FdbDatabase(hall) = unsafe { &*database };
    launch(hall, |hall| {
        let memory = hall.admitted().map(|database| database.memory().share());
        ready(memory.map(|memory| Value::State(CommonState::held(memory)))).boxed_local()
    })
}

pub unsafe extern "C" fn fdb_database_set_shared_state(
    database: *mut FdbDatabase,
    state: *mut c_void,
) {
    let state = unsafe { &*state.cast::<CommonState>() };
    if state.protocol == network::protocol().0 {
        let (FdbDatabase(hall), memory) = (unsafe { &*database }, state.memory.clone());
        hall.visit(move |hall| {
            if let Ok(database) = hall.admitted() {
                database.memory().adopt(memory);
            }
        });
    }
}
