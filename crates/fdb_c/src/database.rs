use std::{
    env,
    ffi::{c_char, c_int},
    path::Path,
};

use bytes::Bytes;
use crustacean_client::{
    cluster::{Cluster, ConnectionString},
    database::Database,
    dialect::ApiVersion,
    transaction::Transaction,
};
use crustacean_core::error::ErrorCode;

use crate::{
    convert::{bytes, status, text},
    future::{FdbFuture, Value, launch},
    network, options, trace,
};

const LOCAL_CLUSTER_FILE: &str = "fdb.cluster";
const DEFAULT_CLUSTER_FILE: &str = "/usr/local/etc/foundationdb/fdb.cluster";

fn cluster_file(requested: Option<String>) -> String {
    requested
        .or_else(|| env::var("FDB_CLUSTER_FILE").ok())
        .or_else(|| {
            Path::new(LOCAL_CLUSTER_FILE)
                .exists()
                .then(|| LOCAL_CLUSTER_FILE.to_owned())
        })
        .unwrap_or_else(|| DEFAULT_CLUSTER_FILE.to_owned())
}

pub enum Location {
    File(Option<String>),
    ConnectionString(String),
}

impl Location {
    fn resolve(self) -> Result<Cluster, ErrorCode> {
        match self {
            Self::ConnectionString(contents) => {
                contents.parse::<ConnectionString>().map(Cluster::from)
            }
            Self::File(requested) => Cluster::from_file(cluster_file(requested)),
        }
    }
}

pub fn open(location: Location) -> Result<Database, ErrorCode> {
    let runtime = network::handle()?;
    let cluster = location
        .resolve()
        .inspect(|cluster| trace::begin(&cluster.connection_string()));
    let version = ApiVersion(network::api_version());
    Ok(Database::open(runtime, cluster, version))
}

fn create(location: Location, out: *mut *mut Database) -> c_int {
    status(open(location).map(|database| unsafe {
        *out = Box::into_raw(Box::new(database));
    }))
}

pub unsafe extern "C" fn fdb_create_database(
    path: *const c_char,
    out: *mut *mut Database,
) -> c_int {
    create(Location::File(unsafe { text(path) }), out)
}

pub unsafe extern "C" fn fdb_create_database_from_connection_string(
    connection: *const c_char,
    out: *mut *mut Database,
) -> c_int {
    let contents = unsafe { text(connection) }.unwrap_or_default();
    create(Location::ConnectionString(contents), out)
}

pub unsafe extern "C" fn fdb_database_destroy(database: *mut Database) {
    match database.is_null() {
        true => (),
        false => drop(unsafe { Box::from_raw(database) }),
    }
}

pub unsafe extern "C" fn fdb_database_set_option(
    database: *mut Database,
    option: c_int,
    value: *const u8,
    len: c_int,
) -> c_int {
    status(options::database(unsafe { &*database }, option, &unsafe {
        bytes(value, len)
    }))
}

pub unsafe extern "C" fn fdb_database_create_transaction(
    database: *mut Database,
    out: *mut *mut Transaction,
) -> c_int {
    unsafe { *out = Box::into_raw(Box::new((*database).transaction())) };
    0
}

pub unsafe extern "C" fn fdb_database_get_client_status(database: *mut Database) -> *mut FdbFuture {
    let database = unsafe { &*database }.clone();
    launch(async move {
        database.read_version().await?;
        let connection = database.cluster()?.connection_string();
        let report = format!(
            r#"{{"Healthy":true,"ClusterID":"{0}","Coordinators":["{1}"],"CurrentCoordinator":"{1}"}}"#,
            connection.as_str(),
            connection.coordinator(),
        );
        Ok(Value::Key(Bytes::from(report)))
    })
}
