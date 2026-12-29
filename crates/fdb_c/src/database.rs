use std::{
    cell::Cell,
    env,
    ffi::{c_char, c_int},
    path::{Path, PathBuf},
    rc::Rc,
};

use crustacean_backup::database::{Database, Dialect};
use crustacean_core::error::ErrorCode;
use crustacean_encryption::json::Json;
use crustacean_native_database::{
    database::{NativeDatabase, Preferences, Sharing},
    record::{Origin, Record, parsed},
    report::{client_report, protocol_text},
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_wire::greeting::ProtocolVersion;
use futures::{FutureExt, future::ready};

use crate::{
    convert::{optional, status, text},
    errors::NETWORK_NOT_SETUP,
    external,
    future::{FdbFuture, Value, launch},
    network::{self, ClientMode, api_version, client_mode},
    options::{self, DATABASE_OPTIONS},
    seats::Remote,
    trace::Diary,
    transaction::{FdbTransaction, Table},
};

pub const RELEASE: &str = "7.3.63";
const LOCAL_CLUSTER_FILE: &str = "fdb.cluster";
const DEFAULT_CLUSTER_FILE: &str = "/usr/local/etc/foundationdb/fdb.cluster";
const FILE_VARIABLE: &str = "FDB_CLUSTER_FILE";

fn cluster_file(requested: Option<String>) -> PathBuf {
    let local = || {
        let is_there = Path::new(LOCAL_CLUSTER_FILE).exists();
        is_there.then(|| LOCAL_CLUSTER_FILE.to_owned())
    };
    requested
        .or_else(|| env::var(FILE_VARIABLE).ok())
        .or_else(local)
        .unwrap_or_else(|| DEFAULT_CLUSTER_FILE.to_owned())
        .into()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Location {
    File(Option<String>),
    ConnectionString(String),
}

impl Location {
    fn record(self) -> Result<Record, Fault> {
        match self {
            Self::ConnectionString(text) => parsed(text.as_bytes()).map(Record::from),
            Self::File(requested) => Record::open(cluster_file(requested)),
        }
    }
}

pub struct Hall {
    database: Result<NativeDatabase, Fault>,
    deferred: Cell<Option<Fault>>,
}

impl Drop for Hall {
    fn drop(&mut self) {
        self.database.iter().for_each(NativeDatabase::close);
    }
}

fn start(location: Location) -> Result<NativeDatabase, Fault> {
    let network = network::seat().ok_or(Fault::genuine(NETWORK_NOT_SETUP))?;
    let record = location.record()?;
    let cluster = record.cluster();
    network::diary()
        .iter()
        .for_each(|diary| diary.begin(&cluster));
    network.station().report(Diary::started(&cluster));
    external::unused().into_iter().for_each(|path| {
        let unused = Event::new(Severity::Alarm, c"ExternalClientNotUsed").unnamed();
        let reason = "the local client serves every database, whatever its version";
        let unused = unused.detail(c"LibraryPath", path.to_string_lossy().into_owned());
        network.station().report(unused.detail(c"Reason", reason));
    });
    let preferences = Preferences {
        api_version: api_version(),
        sharing: match client_mode() {
            ClientMode::Direct => Sharing::Alone,
            ClientMode::MultiVersion => Sharing::WithOtherClients,
        },
        ..Preferences::default()
    };
    Ok(NativeDatabase::with(&network, Rc::new(record), preferences))
}

fn as_one_of_many(database: &NativeDatabase, direct: Json) -> Json {
    let text = |text: &str| Json::Text(text.as_bytes().to_vec());
    let is_healthy = direct.member("Healthy") == Some(&Json::Boolean(true));
    let is_connected = database.directory().is_some();
    let state = match is_connected {
        true => "created",
        false => "initializing",
    };
    let protocol = text(&protocol_text(ProtocolVersion::PLAIN.0));
    let client = Json::object([
        ("ProtocolVersion", protocol.clone()),
        ("ReleaseVersion", text(RELEASE)),
        ("ThreadIndex", Json::Integer(0)),
    ]);
    let record = database.record();
    let connection = match record.origin() {
        Origin::File(path) => format!("file: {}", path.display()),
        Origin::Memory => format!("connection string: {}", record.cluster()),
    };
    Json::object([
        ("AvailableClients", Json::Array(vec![client])),
        ("ConnectionRecord", text(&connection)),
        ("DatabaseStatus", direct),
        ("Healthy", Json::Boolean(is_healthy && is_connected)),
        ("InitializationState", text(state)),
    ])
    .with("ProtocolVersion", is_connected.then_some(protocol))
}

impl Hall {
    fn open(location: Location) -> Self {
        Self {
            database: start(location),
            deferred: Cell::default(),
        }
    }

    pub fn admitted(&self) -> Result<&NativeDatabase, Fault> {
        let database = self.database.as_ref().map_err(|fault| *fault)?;
        self.deferred.get().map_or(Ok(database), Err)
    }

    pub fn ask(
        &self,
        question: impl FnOnce(&NativeDatabase) -> Operation<Value>,
    ) -> Operation<Value> {
        self.admitted()
            .map_or_else(|fault| ready(Err(fault)).boxed_local(), question)
    }

    fn report(&self) -> Json {
        let direct = match self.admitted() {
            Ok(database) => client_report(database),
            Err(fault) => {
                let code = Json::Integer(fault.code.0.into());
                Json::object([("InitializationError", code)])
            }
        };
        match (client_mode(), self.admitted()) {
            (ClientMode::MultiVersion, Ok(database)) => as_one_of_many(database, direct),
            _ => direct,
        }
    }

    fn choose(&self, code: c_int, value: Option<&[u8]>) {
        let chosen = self
            .admitted()
            .and_then(|database| database.option(code, value));
        self.deferred.set(self.deferred.get().or(chosen.err()));
    }

    pub fn table(&self) -> Table {
        let begin = |database: &NativeDatabase| database.begin(Dialect::ReadsItsWrites);
        Table::from(self.admitted().map(begin))
    }
}

#[derive(Clone)]
pub struct FdbDatabase(pub Remote<Hall>);

impl FdbDatabase {
    pub fn inquire(
        &self,
        question: impl FnOnce(&NativeDatabase) -> Operation<Value> + Send + 'static,
    ) -> *mut FdbFuture {
        launch(&self.0, |hall| hall.ask(question))
    }
}

pub fn open(location: Location) -> Result<FdbDatabase, ErrorCode> {
    network::demand()?;
    Ok(FdbDatabase(Remote::seat(move || Hall::open(location))))
}

fn create(location: Location, out: *mut *mut FdbDatabase) -> c_int {
    status(open(location).map(|database| unsafe {
        *out = Box::into_raw(Box::new(database));
    }))
}

pub unsafe extern "C" fn fdb_create_database(
    path: *const c_char,
    out: *mut *mut FdbDatabase,
) -> c_int {
    create(Location::File(unsafe { text(path) }), out)
}

pub unsafe extern "C" fn fdb_create_database_from_connection_string(
    connection: *const c_char,
    out: *mut *mut FdbDatabase,
) -> c_int {
    let contents = unsafe { text(connection) }.unwrap_or_default();
    create(Location::ConnectionString(contents), out)
}

pub unsafe extern "C" fn fdb_database_destroy(database: *mut FdbDatabase) {
    if !database.is_null() {
        drop(unsafe { Box::from_raw(database) });
    }
}

pub unsafe extern "C" fn fdb_database_set_option(
    database: *mut FdbDatabase,
    option: c_int,
    value: *const u8,
    len: c_int,
) -> c_int {
    let value = unsafe { optional(value, len) };
    status(options::known(DATABASE_OPTIONS, option).map(|()| {
        let FdbDatabase(hall) = unsafe { &*database };
        hall.visit(move |hall| hall.choose(option, value.as_deref()));
    }))
}

pub unsafe extern "C" fn fdb_database_create_transaction(
    database: *mut FdbDatabase,
    out: *mut *mut FdbTransaction,
) -> c_int {
    let transaction = FdbTransaction::of(unsafe { &*database }.clone());
    unsafe { *out = Box::into_raw(Box::new(transaction)) };
    0
}

pub unsafe extern "C" fn fdb_database_get_client_status(
    database: *mut FdbDatabase,
) -> *mut FdbFuture {
    let FdbDatabase(hall) = unsafe { &*database };
    launch(hall, |hall| {
        let report = hall.report().to_bytes();
        ready(Ok(Value::Key(report.into()))).boxed_local()
    })
}
