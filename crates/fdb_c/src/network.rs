use std::{
    cell::{Cell, RefCell},
    ffi::{CStr, c_char, c_int, c_void},
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

use crustacean_core::{
    address::{Address, Contact, Ip, Origin},
    error::ErrorCode,
};
use crustacean_native_network::{
    rules::USUAL,
    station::{Native, NativeNetwork},
};
use crustacean_reactor::reactor::{Bell, Errand, Pace, Reactor};
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority, tasks::TaskId};
use crustacean_transport::station::Role;

use crate::{
    convert::{lock, optional, status},
    errors::{
        API_VERSION_ALREADY_SET, API_VERSION_INVALID, API_VERSION_NOT_SUPPORTED, API_VERSION_UNSET,
        NETWORK_ALREADY_SETUP, NETWORK_CANNOT_BE_RESTARTED, NETWORK_NOT_SETUP,
    },
    external::{self, Selected},
    options, seats,
    trace::Diary,
};

pub const MAX_API_VERSION: c_int = 730;
const MIN_API_VERSION: c_int = 23;
const LOAD_WINDOW: f64 = 1.0;
const CLIENT_VERSION: &CStr = c"7.3.63,crustacean,fdb00b073000000";

static API_VERSION: OnceLock<c_int> = OnceLock::new();
static NETWORK: OnceLock<Network> = OnceLock::new();
static CLIENT_MODE: OnceLock<ClientMode> = OnceLock::new();
static HOOKS: Mutex<Vec<Hook>> = Mutex::new(Vec::new());
static LINE: Mutex<Line> = Mutex::new(Line::Waiting(Vec::new()));
static LOAD: AtomicU64 = AtomicU64::new(0);

thread_local! {
    static ROLE: Cell<ThreadRole> = const { Cell::new(ThreadRole::Application) };
    static STAGE: RefCell<Option<Stage>> = const { RefCell::new(None) };
}

enum Line {
    Waiting(Vec<Errand>),
    Open(Bell),
    Closed,
}

struct Stage {
    reactor: Reactor,
    network: NativeNetwork,
    diary: Diary,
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum Network {
    Local,
    External,
}

fn ring(bell: &Bell, errand: Errand) {
    bell.ring(Priority::DEFAULT_ON_MAIN_THREAD, errand)
        .unwrap_or_default();
}

pub fn post(errand: impl FnOnce() + Send + 'static) {
    let errand: Errand = Box::new(errand);
    let refused = match &mut *lock(&LINE) {
        Line::Waiting(waiting) => {
            waiting.push(errand);
            None
        }
        Line::Open(bell) => {
            ring(bell, errand);
            None
        }
        Line::Closed => Some(errand),
    };
    drop(refused);
}

fn open_line(bell: Bell) {
    let mut line = lock(&LINE);
    if let Line::Waiting(waiting) = &mut *line {
        let waiting = std::mem::take(waiting);
        waiting.into_iter().for_each(|errand| ring(&bell, errand));
        *line = Line::Open(bell);
    }
}

fn is_unused() -> bool {
    matches!(*lock(&LINE), Line::Waiting(_))
}

fn nowhere() -> Contact {
    Contact {
        primary: Address {
            flags: 0,
            ip: Ip::Four(0),
            port: 0,
            origin: Origin::Literal,
        },
        secondary: None,
    }
}

fn spent() -> f64 {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &raw mut time) };
    time.tv_sec as f64 + time.tv_nsec as f64 * 1e-9
}

async fn measure_load(reactor: Reactor) -> Result<(), Fault> {
    loop {
        let (began, busy) = (Instant::now(), spent());
        reactor.pause(LOAD_WINDOW, Priority::DEFAULT_DELAY).await?;
        let share = (spent() - busy) / began.elapsed().as_secs_f64();
        LOAD.store(share.clamp(0.0, 1.0).to_bits(), Ordering::Relaxed);
    }
}

fn serve() -> Result<(), ErrorCode> {
    is_unused()
        .then_some(())
        .ok_or(NETWORK_CANNOT_BE_RESTARTED)?;
    let diary = Diary::default();
    let reactor =
        Reactor::new(Pace::default(), diary.clone()).map_err(|_| ErrorCode::INTERNAL_ERROR)?;
    let network = Native::open(reactor.clone(), Role::Client, nowhere(), USUAL);
    ROLE.set(ThreadRole::Network);
    STAGE.set(Some(Stage {
        reactor: reactor.clone(),
        network: network.clone(),
        diary: diary.clone(),
    }));
    let measuring = TaskId::spawn(measure_load(reactor.clone()), |_| {});
    open_line(reactor.bell());
    let served = reactor.run();
    *lock(&LINE) = Line::Closed;
    measuring.cancel();
    seats::clear();
    network.station().close();
    STAGE.set(None);
    diary.finish();
    served.map_err(|_| ErrorCode::INTERNAL_ERROR)
}

pub fn seat() -> Option<NativeNetwork> {
    STAGE.with_borrow(|stage| stage.as_ref().map(|stage| stage.network.clone()))
}

pub fn diary() -> Option<Diary> {
    STAGE.with_borrow(|stage| stage.as_ref().map(|stage| stage.diary.clone()))
}

fn leave() {
    let reactor = STAGE.with_borrow(|stage| stage.as_ref().map(|stage| stage.reactor.clone()));
    reactor.iter().for_each(Reactor::stop);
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

pub fn busyness() -> f64 {
    f64::from_bits(LOAD.load(Ordering::Relaxed))
}

pub fn demand() -> Result<(), ErrorCode> {
    NETWORK.get().map(|_| ()).ok_or(NETWORK_NOT_SETUP)
}

fn set_up() -> Result<(), ErrorCode> {
    let version = API_VERSION.get().ok_or(API_VERSION_UNSET)?;
    let network = match NETWORK.get() {
        Some(_) => Err(NETWORK_ALREADY_SETUP),
        None => external::select(*version).map(|selected| match selected {
            Selected::Local => Network::Local,
            Selected::External => Network::External,
        }),
    }?;
    NETWORK.set(network).map_err(|_| NETWORK_ALREADY_SETUP)
}

fn run() -> Result<(), ErrorCode> {
    match NETWORK.get().ok_or(NETWORK_NOT_SETUP)? {
        Network::Local => serve(),
        Network::External => external::run_network(),
    }?;
    let hooks = std::mem::take(&mut *lock(&HOOKS));
    hooks
        .into_iter()
        .for_each(|hook| unsafe { (hook.run)(hook.parameter) });
    ROLE.set(ThreadRole::Application);
    Ok(())
}

fn stop() -> Result<(), ErrorCode> {
    match NETWORK.get().ok_or(NETWORK_NOT_SETUP)? {
        Network::Local => {
            post(leave);
            Ok(())
        }
        Network::External => external::stop_network(),
    }
}

fn stay_loaded() {
    let mut place = std::mem::MaybeUninit::<libc::Dl_info>::zeroed();
    let own = fdb_select_api_version_impl as *const c_void;
    let found = unsafe { libc::dladdr(own, place.as_mut_ptr()) };
    let path = unsafe { place.assume_init() }.dli_fname;
    if found != 0 && !path.is_null() {
        unsafe {
            libc::dlopen(
                path,
                libc::RTLD_LAZY | libc::RTLD_NOLOAD | libc::RTLD_NODELETE,
            )
        };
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
    stay_loaded();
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
    let value = unsafe { optional(value, len) }.unwrap_or_default();
    status(options::network(option, &value))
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
    status(demand().map(|()| lock(&HOOKS).push(Hook { run, parameter })))
}
