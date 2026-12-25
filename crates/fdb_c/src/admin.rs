use std::ffi::{c_int, c_void};

use crustacean_client::database::Database;
use crustacean_core::error::ErrorCode;

use crate::{
    convert::bytes,
    errors::{SNAPSHOT_COMMAND_NOT_ALLOWED, SNAPSHOT_IDENTIFIER_INVALID},
    future::{FdbFuture, Value, launch, ready},
    network,
};

const PROTOCOL: u64 = 0x0FDB_00B0_7300_0000;
const UID_LENGTH: usize = 32;

pub unsafe extern "C" fn fdb_database_reboot_worker(
    database: *mut Database,
    address: *const u8,
    len: c_int,
    _check: c_int,
    _duration: c_int,
) -> *mut FdbFuture {
    let database = unsafe { &*database }.clone();
    let address = unsafe { bytes(address, len) };
    launch(async move {
        let connection = database.cluster()?.connection_string();
        match address == connection.coordinator() {
            true => database.reboot().await.map(|_| Value::Int64(1)),
            false => Ok(Value::Int64(0)),
        }
    })
}

pub unsafe extern "C" fn fdb_database_force_recovery_with_data_loss(
    database: *mut Database,
    _datacenter: *const u8,
    _len: c_int,
) -> *mut FdbFuture {
    let database = unsafe { &*database }.clone();
    launch(async move { database.read_version().await.map(|_| Value::Nothing) })
}

pub unsafe extern "C" fn fdb_database_create_snapshot(
    _database: *mut Database,
    uid: *const u8,
    uid_len: c_int,
    _command: *const u8,
    _command_len: c_int,
) -> *mut FdbFuture {
    let uid = unsafe { bytes(uid, uid_len) };
    let well_formed = uid.len() == UID_LENGTH && uid.iter().all(u8::is_ascii_hexdigit);
    ready(Err(match well_formed {
        true => SNAPSHOT_COMMAND_NOT_ALLOWED,
        false => SNAPSHOT_IDENTIFIER_INVALID,
    }))
}

pub extern "C" fn fdb_database_get_main_thread_busyness(_database: *mut Database) -> f64 {
    network::busyness()
}

pub unsafe extern "C" fn fdb_database_get_server_protocol(
    database: *mut Database,
    expected: u64,
) -> *mut FdbFuture {
    let database = unsafe { &*database }.clone();
    launch(async move {
        database.read_version().await?;
        match expected {
            PROTOCOL => std::future::pending().await,
            _ => Ok(Value::Uint64(PROTOCOL)),
        }
    })
}

pub extern "C" fn fdb_database_create_shared_state(_database: *mut Database) -> *mut FdbFuture {
    ready(Err(ErrorCode::UNSUPPORTED_OPERATION))
}

pub extern "C" fn fdb_database_set_shared_state(_database: *mut Database, _state: *mut c_void) {}

pub extern "C" fn fdb_use_future_protocol_version() {}
