use std::{
    cell::Cell,
    ffi::{CStr, c_char, c_int, c_void},
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

use crustacean_client::database::lock;
use crustacean_core::error::ErrorCode;
use tokio::{
    runtime::{Builder, Handle, Runtime},
    sync::Notify,
};

use crate::{
    convert::{bytes, status},
    errors::{
        API_VERSION_ALREADY_SET, API_VERSION_INVALID, API_VERSION_NOT_SUPPORTED, API_VERSION_UNSET,
        NETWORK_ALREADY_SETUP, NETWORK_CANNOT_BE_RESTARTED, NETWORK_NOT_SETUP,
    },
    external::{self, Selected},
    options, trace,
};

pub const MAX_API_VERSION: c_int = 730;
const MIN_API_VERSION: c_int = 23;
const LOAD_WINDOW: Duration = Duration::from_secs(1);
const CLIENT_VERSION: &CStr = c"7.3.63,crustacean,fdb00b073000000";

static API_VERSION: OnceLock<c_int> = OnceLock::new();
static NETWORK: OnceLock<Network> = OnceLock::new();
static CLIENT_MODE: OnceLock<ClientMode> = OnceLock::new();
static HOOKS: Mutex<Vec<Hook>> = Mutex::new(Vec::new());

thread_local! {
    static ROLE: Cell<ThreadRole> = const { Cell::new(ThreadRole::Application) };
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ClientMode {
    Direct,
    MultiVersion,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ThreadRole {
    Application,
    Network,
}

struct Hook {
    run: unsafe extern "C" fn(*mut c_void),
    parameter: *mut c_void,
}

unsafe impl Send for Hook {}

struct Load {
    measured: Instant,
    busy: Duration,
    ratio: f64,
}

impl Load {
    fn update(&mut self, busy: Duration) -> f64 {
        let elapsed = self.measured.elapsed();
        if elapsed >= LOAD_WINDOW {
            let share = busy.saturating_sub(self.busy).as_secs_f64() / elapsed.as_secs_f64();
            *self = Self {
                measured: Instant::now(),
                busy,
                ratio: share.min(1.0),
            };
        }
        self.ratio
    }
}

struct LocalNetwork {
    runtime: Mutex<Option<Runtime>>,
    handle: Handle,
    stop: Notify,
    load: Mutex<Load>,
}

impl LocalNetwork {
    fn new() -> Result<Self, ErrorCode> {
        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| ErrorCode::INTERNAL_ERROR)?;
        Ok(Self {
            handle: runtime.handle().clone(),
            runtime: Mutex::new(Some(runtime)),
            stop: Notify::new(),
            load: Mutex::new(Load {
                measured: Instant::now(),
                busy: Duration::ZERO,
                ratio: 0.0,
            }),
        })
    }

    fn run(&self) -> Result<(), ErrorCode> {
        let runtime = lock(&self.runtime)
            .take()
            .ok_or(NETWORK_CANNOT_BE_RESTARTED)?;
        ROLE.set(ThreadRole::Network);
        runtime.block_on(self.stop.notified());
        drop(runtime);
        trace::finish();
        Ok(())
    }
}

enum Network {
    Local(Box<LocalNetwork>),
    External,
}

pub fn api_version() -> c_int {
    API_VERSION.get().copied().unwrap_or(MAX_API_VERSION)
}

pub fn client_mode() -> ClientMode {
    CLIENT_MODE.get().copied().unwrap_or(ClientMode::Direct)
}

pub fn serve_multiple_versions() -> Result<(), ErrorCode> {
    CLIENT_MODE.get_or_init(|| ClientMode::MultiVersion);
    Ok(())
}

pub fn thread_role() -> ThreadRole {
    ROLE.get()
}

pub fn handle() -> Result<Handle, ErrorCode> {
    local().map(|network| network.handle.clone())
}

pub fn busyness() -> f64 {
    local().map_or(0.0, |network| {
        lock(&network.load).update(network.handle.metrics().worker_total_busy_duration(0))
    })
}

fn local() -> Result<&'static LocalNetwork, ErrorCode> {
    match NETWORK.get() {
        Some(Network::Local(network)) => Ok(network),
        Some(Network::External) | None => Err(NETWORK_NOT_SETUP),
    }
}

fn set_up() -> Result<(), ErrorCode> {
    let version = API_VERSION.get().ok_or(API_VERSION_UNSET)?;
    let network = match NETWORK.get() {
        Some(_) => Err(NETWORK_ALREADY_SETUP),
        None => match external::select(*version)? {
            Selected::Local => LocalNetwork::new().map(Box::new).map(Network::Local),
            Selected::External => Ok(Network::External),
        },
    }?;
    NETWORK.set(network).map_err(|_| NETWORK_ALREADY_SETUP)
}

fn run() -> Result<(), ErrorCode> {
    match NETWORK.get().ok_or(NETWORK_NOT_SETUP)? {
        Network::Local(network) => network.run(),
        Network::External => external::run_network(),
    }?;
    std::mem::take(&mut *lock(&HOOKS))
        .into_iter()
        .for_each(|hook| unsafe { (hook.run)(hook.parameter) });
    ROLE.set(ThreadRole::Application);
    Ok(())
}

fn stop() -> Result<(), ErrorCode> {
    match NETWORK.get().ok_or(NETWORK_NOT_SETUP)? {
        Network::Local(network) => {
            network.stop.notify_one();
            Ok(())
        }
        Network::External => external::stop_network(),
    }
}

fn select(runtime_version: c_int, header_version: c_int) -> Result<(), ErrorCode> {
    match (runtime_version, header_version) {
        _ if API_VERSION.get().is_some() => Err(API_VERSION_ALREADY_SET),
        (runtime, header) if runtime > header => Err(API_VERSION_INVALID),
        (_, header) if header > MAX_API_VERSION => Err(API_VERSION_NOT_SUPPORTED),
        (..MIN_API_VERSION, _) => Err(API_VERSION_NOT_SUPPORTED),
        (runtime, _) => API_VERSION
            .set(runtime)
            .map_err(|_| API_VERSION_ALREADY_SET),
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn fdb_select_api_version_impl(runtime: c_int, header: c_int) -> c_int {
    status(select(runtime, header))
}

#[unsafe(no_mangle)]
pub extern "C" fn fdb_get_max_api_version() -> c_int {
    MAX_API_VERSION
}

#[unsafe(no_mangle)]
pub extern "C" fn fdb_get_client_version() -> *const c_char {
    CLIENT_VERSION.as_ptr()
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn fdb_network_set_option(
    option: c_int,
    value: *const u8,
    len: c_int,
) -> c_int {
    status(options::network(option, &unsafe { bytes(value, len) }))
}

#[unsafe(no_mangle)]
pub extern "C" fn fdb_setup_network() -> c_int {
    status(set_up())
}

#[unsafe(no_mangle)]
pub extern "C" fn fdb_run_network() -> c_int {
    status(run())
}

#[unsafe(no_mangle)]
pub extern "C" fn fdb_stop_network() -> c_int {
    status(stop())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn fdb_add_network_thread_completion_hook(
    run: unsafe extern "C" fn(*mut c_void),
    parameter: *mut c_void,
) -> c_int {
    lock(&HOOKS).push(Hook { run, parameter });
    0
}
