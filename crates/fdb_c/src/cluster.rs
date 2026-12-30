use std::ffi::{c_char, c_int};

use crustacean_core::error::ErrorCode;

use crate::{
    convert::{bytes, text},
    database::{FdbDatabase, Location, open},
    errors::INVALID_DATABASE_NAME,
    future::{FdbFuture, Value, ready},
};

#[derive(Clone)]
pub struct FdbCluster(Option<String>);

impl FdbCluster {
    pub fn new(path: Option<String>) -> Self {
        Self(path)
    }

    pub fn path(&self) -> Option<String> {
        self.0.clone()
    }
}

pub unsafe extern "C" fn fdb_create_cluster(path: *const c_char) -> *mut FdbFuture {
    ready(Ok(Value::Cluster(FdbCluster(unsafe { text(path) }))))
}

pub unsafe extern "C" fn fdb_cluster_destroy(cluster: *mut FdbCluster) {
    match cluster.is_null() {
        true => (),
        false => drop(unsafe { Box::from_raw(cluster) }),
    }
}

pub unsafe extern "C" fn fdb_cluster_set_option(
    _: *mut FdbCluster,
    _: c_int,
    _: *const u8,
    _: c_int,
) -> c_int {
    ErrorCode::INVALID_OPTION.0
}

pub unsafe extern "C" fn fdb_cluster_create_database(
    cluster: *mut FdbCluster,
    name: *const u8,
    len: c_int,
) -> *mut FdbFuture {
    let FdbCluster(path) = unsafe { &*cluster }.clone();
    ready(match unsafe { bytes(name, len) }.as_ref() {
        b"DB" => open(Location::File(path)).map(Value::Database),
        _ => Err(INVALID_DATABASE_NAME),
    })
}

pub unsafe extern "C" fn fdb_future_get_cluster(
    future: *mut FdbFuture,
    out: *mut *mut FdbCluster,
) -> c_int {
    unsafe { &*future }.inspect(|value| match value {
        Value::Cluster(cluster) => {
            unsafe { *out = Box::into_raw(Box::new(cluster.clone())) };
            Some(())
        }
        _ => None,
    })
}

pub unsafe extern "C" fn fdb_future_get_database(
    future: *mut FdbFuture,
    out: *mut *mut FdbDatabase,
) -> c_int {
    unsafe { &*future }.inspect(|value| match value {
        Value::Database(database) => {
            unsafe { *out = Box::into_raw(Box::new(database.clone())) };
            Some(())
        }
        _ => None,
    })
}
