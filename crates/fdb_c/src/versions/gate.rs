use std::{
    ffi::{c_char, c_int, c_void},
    sync::Arc,
};

use crustacean_core::error::ErrorCode;

use crate::{
    clients::{self, Assignment, Client},
    cluster::FdbCluster,
    convert::{bytes, optional, status, text},
    database::{FdbDatabase, Location},
    errors::{INVALID_DATABASE_NAME, NETWORK_NOT_SETUP, checked},
    exports::Api,
    future::{FdbFuture, FdbKeyValue, Notify, Value, ready},
    granules::{
        FdbEncryptionContext, FdbGranuleMutation, FdbResult, FdbTenantPrefix, GranuleContext, Stage,
    },
    network,
    options::{self, DATABASE_OPTIONS, TRANSACTION_OPTIONS},
    tenant::FdbTenant,
    transaction::FdbTransaction,
    versions::{
        Chosen, Station,
        hub::Hub,
        lodging::Lodging,
        quest::{Held, Origin, Quest, Service},
        relay::{Ending, Inner, Relay, held, owned},
    },
};

const NO_VERSION: i64 = -1;

pub trait Layered: Sized {
    type Layer;

    unsafe fn layer<'a>(self) -> &'a Self::Layer;
}

impl Layered for *mut FdbDatabase {
    type Layer = Arc<Hub>;

    unsafe fn layer<'a>(self) -> &'a Arc<Hub> {
        unsafe { &*self.cast() }
    }
}

impl Layered for *mut FdbTenant {
    type Layer = Arc<Lodging>;

    unsafe fn layer<'a>(self) -> &'a Arc<Lodging> {
        unsafe { &*self.cast() }
    }
}

impl Layered for *mut FdbTransaction {
    type Layer = Arc<Quest>;

    unsafe fn layer<'a>(self) -> &'a Arc<Quest> {
        unsafe { &*self.cast() }
    }
}

impl Layered for *mut FdbFuture {
    type Layer = Relay;

    unsafe fn layer<'a>(self) -> &'a Relay {
        unsafe { &*self.cast() }
    }
}

unsafe fn hand_out<T, H>(value: T, out: *mut *mut H) {
    unsafe { *out = Box::into_raw(Box::new(value)).cast() };
}

unsafe fn take_back<T, H>(handle: *mut H) {
    if !handle.is_null() {
        drop(unsafe { Box::from_raw(handle.cast::<T>()) });
    }
}

fn opened(location: Location) -> Result<Arc<Hub>, ErrorCode> {
    network::demand()?;
    let Assignment { own, clients } = clients::assign().ok_or(NETWORK_NOT_SETUP)?;
    Hub::open(location, own, clients)
}

fn from_own(value: Result<Value, ErrorCode>) -> *mut FdbFuture {
    match clients::own() {
        None => Relay::settled(Err(NETWORK_NOT_SETUP)),
        Some(own) => {
            let inner = Inner::new(&own, ready(value));
            Relay::start(Some(inner), &[], Ending::Plain)
        }
    }
}

unsafe fn create(location: Location, out: *mut *mut FdbDatabase) -> c_int {
    status(opened(location).map(|hub| unsafe { hand_out(hub, out) }))
}

pub unsafe fn fdb_create_database(path: *const c_char, out: *mut *mut FdbDatabase) -> c_int {
    unsafe { create(Location::File(text(path)), out) }
}

pub unsafe fn fdb_create_database_from_connection_string(
    connection: *const c_char,
    out: *mut *mut FdbDatabase,
) -> c_int {
    unsafe {
        let contents = text(connection).unwrap_or_default();
        create(Location::ConnectionString(contents), out)
    }
}

pub unsafe fn fdb_database_destroy(database: *mut FdbDatabase) {
    unsafe { take_back::<Arc<Hub>, _>(database) };
}

pub unsafe fn fdb_database_set_option(
    database: *mut FdbDatabase,
    option: c_int,
    value: *const u8,
    len: c_int,
) -> c_int {
    let chosen = Chosen::new(option, unsafe { optional(value, len) });
    let known = options::known(DATABASE_OPTIONS, option);
    status(known.and_then(|()| unsafe { database.layer() }.choose(chosen)))
}

pub unsafe fn fdb_database_create_transaction(
    database: *mut FdbDatabase,
    out: *mut *mut FdbTransaction,
) -> c_int {
    unsafe {
        let quest = Quest::begin(Origin::Database(database.layer().clone()));
        hand_out(quest, out);
    }
    0
}

pub unsafe fn fdb_database_get_client_status(database: *mut FdbDatabase) -> *mut FdbFuture {
    unsafe { database.layer() }.status()
}

pub unsafe fn fdb_database_get_main_thread_busyness(database: *mut FdbDatabase) -> f64 {
    let own = network::busyness();
    unsafe { database.layer() }.busyness().max(own)
}

pub unsafe fn fdb_database_get_server_protocol(
    database: *mut FdbDatabase,
    expected: u64,
) -> *mut FdbFuture {
    unsafe { database.layer() }.protocol(expected)
}

pub unsafe fn fdb_database_reboot_worker(
    database: *mut FdbDatabase,
    address: *const u8,
    len: c_int,
    check: c_int,
    duration: c_int,
) -> *mut FdbFuture {
    let hub = unsafe { database.layer() };
    match hub.is_connected() {
        false => from_own(Ok(Value::Int64(0))),
        true => hub.ask(|api, database| {
            let reboot = api.fdb_database_reboot_worker?;
            Some(unsafe { reboot(database, address, len, check, duration) })
        }),
    }
}

pub unsafe fn fdb_database_set_shared_state(database: *mut FdbDatabase, state: *mut c_void) {
    unsafe { database.layer() }.adopt_state(state);
}

pub unsafe fn fdb_database_open_tenant(
    database: *mut FdbDatabase,
    name: *const u8,
    len: c_int,
    out: *mut *mut FdbTenant,
) -> c_int {
    unsafe {
        let lodging = Lodging::open(database.layer().clone(), bytes(name, len));
        hand_out(lodging, out);
    }
    0
}

pub unsafe fn fdb_tenant_destroy(tenant: *mut FdbTenant) {
    unsafe { take_back::<Arc<Lodging>, _>(tenant) };
}

pub unsafe fn fdb_tenant_create_transaction(
    tenant: *mut FdbTenant,
    out: *mut *mut FdbTransaction,
) -> c_int {
    unsafe {
        let quest = Quest::begin(Origin::Tenant(tenant.layer().clone()));
        hand_out(quest, out);
    }
    0
}

pub unsafe fn fdb_transaction_destroy(transaction: *mut FdbTransaction) {
    unsafe { take_back::<Arc<Quest>, _>(transaction) };
}

pub unsafe fn fdb_transaction_reset(transaction: *mut FdbTransaction) {
    unsafe { transaction.layer() }.reset();
}

pub unsafe fn fdb_transaction_set_option(
    transaction: *mut FdbTransaction,
    option: c_int,
    value: *const u8,
    len: c_int,
) -> c_int {
    let chosen = Chosen::new(option, unsafe { optional(value, len) });
    let known = options::known(TRANSACTION_OPTIONS, option);
    status(known.and_then(|()| unsafe { transaction.layer() }.choose(chosen)))
}

pub unsafe fn fdb_transaction_on_error(
    transaction: *mut FdbTransaction,
    error: c_int,
) -> *mut FdbFuture {
    unsafe { transaction.layer() }.recover(error)
}

pub unsafe fn fdb_transaction_get_committed_version(
    transaction: *mut FdbTransaction,
    out: *mut i64,
) -> c_int {
    unsafe { *out = NO_VERSION };
    unsafe { transaction.layer() }.judge(|api, transaction| {
        let get = api.fdb_transaction_get_committed_version?;
        Some(unsafe { get(transaction, out) })
    })
}

enum Harvest {
    Found {
        client: Arc<Client>,
        result: *mut FdbResult,
    },
    Failed(ErrorCode),
}

impl Drop for Harvest {
    fn drop(&mut self) {
        if let Self::Found { client, result } = self
            && let Some(destroy) = client.api.fdb_result_destroy
        {
            unsafe { destroy(*result) };
        }
    }
}

impl Harvest {
    fn of(client: &Arc<Client>, result: Option<*mut FdbResult>) -> Self {
        result.map_or(Self::Failed(ErrorCode::UNSUPPORTED_OPERATION), |result| {
            Self::Found {
                client: client.clone(),
                result,
            }
        })
    }

    fn handle(self) -> *mut FdbResult {
        Box::into_raw(Box::new(self)).cast()
    }

    fn look(&self, read: impl FnOnce(&Api, *mut FdbResult) -> Option<c_int>) -> c_int {
        let missing = ErrorCode::UNSUPPORTED_OPERATION.0;
        match self {
            Self::Failed(error) => error.0,
            Self::Found { client, result } => read(&client.api, *result).unwrap_or(missing),
        }
    }
}

unsafe fn outcome_of(future: *mut FdbFuture) -> Result<(), ErrorCode> {
    let relay = unsafe { future.layer() };
    relay.block()?;
    checked(relay.error())
}

#[derive(Clone, Copy)]
struct Reading {
    begin: *const u8,
    begin_len: c_int,
    end: *const u8,
    end_len: c_int,
    begin_version: i64,
    read_version: i64,
}

impl Reading {
    fn start(self, held: &Held, version: *mut i64) -> Result<Inner, ErrorCode> {
        Inner::of(held.client(), |api| {
            let start = api.fdb_transaction_read_blob_granules_start?;
            Some(unsafe {
                start(
                    held.transaction(),
                    self.begin,
                    self.begin_len,
                    self.end,
                    self.end_len,
                    self.begin_version,
                    self.read_version,
                    version,
                )
            })
        })
    }

    fn finish(self, held: &Held, started: &Inner, mut context: GranuleContext) -> Harvest {
        let finish = held.client().api.fdb_transaction_read_blob_granules_finish;
        let result = finish.map(|finish| unsafe {
            finish(
                held.transaction(),
                started.surrender(),
                self.begin,
                self.begin_len,
                self.end,
                self.end_len,
                self.begin_version,
                self.read_version,
                &raw mut context,
            )
        });
        Harvest::of(held.client(), result)
    }

    fn harvested(self, quest: &Quest, context: GranuleContext) -> Harvest {
        let Service { held, changed } = quest.service();
        let read_version = Box::into_raw(Box::new(self.read_version));
        let started = match &held {
            None => Ok(quest.wait(&changed, Ending::Plain)),
            Some(held) => self
                .start(held, read_version)
                .map(|inner| Relay::start(Some(inner), &[&changed], Ending::Plain)),
        };
        let harvest = started.map(|started| {
            let outcome = unsafe { outcome_of(started) };
            let inner = unsafe { started.layer() }.inner();
            let known = Self {
                read_version: unsafe { read_version.read_volatile() },
                ..self
            };
            if inner.is_none_or(Inner::is_ready) {
                drop(unsafe { Box::from_raw(read_version) });
            }
            let harvest = match (outcome, held.as_ref().zip(inner), context.stage()) {
                (Err(error), _, _) => Harvest::Failed(error),
                (Ok(()), _, Stage::Planned) => {
                    Harvest::Failed(ErrorCode::BLOB_GRANULE_NOT_MATERIALIZED)
                }
                (Ok(()), Some((held, inner)), Stage::Read) => known.finish(held, inner, context),
                (Ok(()), None, _) => Harvest::Failed(ErrorCode::INTERNAL_ERROR),
            };
            unsafe { fdb_future_destroy(started) };
            harvest
        });
        harvest.unwrap_or_else(|error| {
            drop(unsafe { Box::from_raw(read_version) });
            Harvest::Failed(error)
        })
    }
}

pub unsafe fn fdb_transaction_read_blob_granules(
    transaction: *mut FdbTransaction,
    begin: *const u8,
    begin_len: c_int,
    end: *const u8,
    end_len: c_int,
    begin_version: i64,
    read_version: i64,
    context: GranuleContext,
) -> *mut FdbResult {
    let reading = Reading {
        begin,
        begin_len,
        end,
        end_len,
        begin_version,
        read_version,
    };
    reading
        .harvested(unsafe { transaction.layer() }, context)
        .handle()
}

pub unsafe fn fdb_transaction_read_blob_granules_description(
    transaction: *mut FdbTransaction,
    begin: *const u8,
    begin_len: c_int,
    end: *const u8,
    end_len: c_int,
    begin_version: i64,
    read_version: i64,
    out_read_version: *mut i64,
) -> *mut FdbFuture {
    unsafe { transaction.layer() }.ask(|api, transaction| {
        let start = api.fdb_transaction_read_blob_granules_start?;
        Some(unsafe {
            start(
                transaction,
                begin,
                begin_len,
                end,
                end_len,
                begin_version,
                read_version,
                out_read_version,
            )
        })
    })
}

pub unsafe fn fdb_transaction_read_blob_granules_finish(
    _: *mut FdbTransaction,
    _: *mut FdbFuture,
    _: *const u8,
    _: c_int,
    _: *const u8,
    _: c_int,
    _: i64,
    _: i64,
    _: *mut GranuleContext,
) -> *mut FdbResult {
    Harvest::Failed(ErrorCode::UNSUPPORTED_OPERATION).handle()
}

type Parse = unsafe extern "C" fn(
    *const u8,
    c_int,
    *const FdbTenantPrefix,
    *const FdbEncryptionContext,
) -> *mut FdbResult;

unsafe fn parsed(
    parse: Parse,
    data: *const u8,
    len: c_int,
    tenant: *const FdbTenantPrefix,
    encryption: *const FdbEncryptionContext,
) -> *mut FdbResult {
    let harvest = match clients::own() {
        None => Harvest::Failed(NETWORK_NOT_SETUP),
        Some(own) => Harvest::of(&own, Some(unsafe { parse(data, len, tenant, encryption) })),
    };
    harvest.handle()
}

pub unsafe fn fdb_readbg_parse_snapshot_file(
    data: *const u8,
    len: c_int,
    tenant: *const FdbTenantPrefix,
    encryption: *const FdbEncryptionContext,
) -> *mut FdbResult {
    let parse = crate::granules::fdb_readbg_parse_snapshot_file;
    unsafe { parsed(parse, data, len, tenant, encryption) }
}

pub unsafe fn fdb_readbg_parse_delta_file(
    data: *const u8,
    len: c_int,
    tenant: *const FdbTenantPrefix,
    encryption: *const FdbEncryptionContext,
) -> *mut FdbResult {
    let parse = crate::granules::fdb_readbg_parse_delta_file;
    unsafe { parsed(parse, data, len, tenant, encryption) }
}

pub unsafe fn fdb_result_destroy(result: *mut FdbResult) {
    unsafe { take_back::<Harvest, _>(result) };
}

pub unsafe fn fdb_result_get_keyvalue_array(
    result: *mut FdbResult,
    out_entries: *mut *const FdbKeyValue,
    out_count: *mut c_int,
    out_more: *mut c_int,
) -> c_int {
    unsafe { &*result.cast::<Harvest>() }.look(|api, result| {
        let get = api.fdb_result_get_keyvalue_array?;
        Some(unsafe { get(result, out_entries, out_count, out_more) })
    })
}

pub unsafe fn fdb_result_get_bg_mutations_array(
    result: *mut FdbResult,
    out_mutations: *mut *const FdbGranuleMutation,
    out_count: *mut c_int,
) -> c_int {
    unsafe { &*result.cast::<Harvest>() }.look(|api, result| {
        let get = api.fdb_result_get_bg_mutations_array?;
        Some(unsafe { get(result, out_mutations, out_count) })
    })
}

pub unsafe fn fdb_future_destroy(future: *mut FdbFuture) {
    if !future.is_null() {
        unsafe { owned(future) }.cancel();
    }
}

pub unsafe fn fdb_future_cancel(future: *mut FdbFuture) {
    unsafe { held(future) }.cancel();
}

pub unsafe fn fdb_future_release_memory(future: *mut FdbFuture) {
    unsafe { future.layer() }.release();
}

pub unsafe fn fdb_future_block_until_ready(future: *mut FdbFuture) -> c_int {
    status(unsafe { future.layer() }.block())
}

pub unsafe fn fdb_future_is_ready(future: *mut FdbFuture) -> c_int {
    c_int::from(unsafe { future.layer() }.is_ready())
}

pub unsafe fn fdb_future_set_callback(
    future: *mut FdbFuture,
    notify: Notify,
    parameter: *mut c_void,
) -> c_int {
    status(unsafe { held(future) }.subscribe(notify, parameter))
}

pub unsafe fn fdb_future_get_error(future: *mut FdbFuture) -> c_int {
    unsafe { future.layer() }.error()
}

pub unsafe fn fdb_create_cluster(path: *const c_char) -> *mut FdbFuture {
    from_own(Ok(Value::Cluster(FdbCluster::new(unsafe { text(path) }))))
}

pub unsafe fn fdb_cluster_destroy(cluster: *mut FdbCluster) {
    unsafe { crate::cluster::fdb_cluster_destroy(cluster) };
}

pub unsafe fn fdb_cluster_set_option(
    cluster: *mut FdbCluster,
    option: c_int,
    value: *const u8,
    len: c_int,
) -> c_int {
    unsafe { crate::cluster::fdb_cluster_set_option(cluster, option, value, len) }
}

pub unsafe fn fdb_cluster_create_database(
    cluster: *mut FdbCluster,
    name: *const u8,
    len: c_int,
) -> *mut FdbFuture {
    let path = unsafe { &*cluster }.path();
    from_own(match unsafe { bytes(name, len) }.as_ref() {
        b"DB" => opened(Location::File(path)).map(Value::Hub),
        _ => Err(INVALID_DATABASE_NAME),
    })
}

pub unsafe fn fdb_future_get_database(future: *mut FdbFuture, out: *mut *mut FdbDatabase) -> c_int {
    unsafe { future.layer() }.look(|_, inner| {
        Some(unsafe { &*inner }.inspect(|value| match value {
            Value::Hub(hub) => {
                unsafe { hand_out(hub.clone(), out) };
                Some(())
            }
            _ => None,
        }))
    })
}
