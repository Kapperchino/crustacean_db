use std::{
    collections::BTreeMap,
    env,
    ffi::{CStr, OsStr, c_char, c_int, c_void},
    fs,
    path::{Path, PathBuf, absolute},
    process,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    thread::{Builder, JoinHandle},
};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_encryption::json::Json;
use crustacean_native_client::{
    libraries::{Afterlife, Loaded, Release, copies},
    library_symbols::SYMBOLS,
    multi_version::{
        BuiltIn, EnvironmentNumber, Library, Origin, Protocol, Route, Shortcut, option_values,
        transport_id,
    },
    network_wishes::{NetworkGrant, NetworkRight, Progress, Setup, Versions},
    wishes::Parameter,
};
use crustacean_runtime::event::{Event, Severity};

use crate::{
    convert::lock,
    errors::{
        ALL_EXTERNAL_CLIENTS_FAILED, ENVIRONMENT_OPTION_FAILED, FILE_NOT_FOUND,
        NETWORK_ALREADY_SETUP, checked,
    },
    exports::Api,
    network::{Hook, api_version, client_version, hooks, serve_multiple_versions, tell},
    offstage::Offstage,
    options, trace,
    versions::Chosen,
};

const EXTERNAL_CLIENT: c_int = 1_001;
const TRANSPORT_ID: c_int = 1_002;
const SUPPORTED_VERSIONS: c_int = 1_000;
const TRACE_IDENTIFIER: c_int = 36;
const OLDEST_HEADER: c_int = 400;
const FIRST_WITH_TRACE_IDENTIFIER: c_int = 630;
const FIRST_WITH_STRICT_LOADING: c_int = 730;
const FIRST_THAT_FORGETS_CONNECTIONS: Protocol = Protocol(0x0fdb_00b0_6201_0001);
const SEPARATOR: u8 = b':';
const VARIABLE_PREFIX: &str = "FDB_NETWORK_OPTION_";
const TEMPORARY_FOLDER: &str = "/tmp";

static PLAN: Mutex<Option<Plan>> = Mutex::new(None);
static CREW: OnceLock<Crew> = OnceLock::new();

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Text,
    Number,
}

const VARIABLES: [(&str, c_int, Kind); 44] = [
    ("LOCAL_ADDRESS", 10, Kind::Text),
    ("CLUSTER_FILE", 20, Kind::Text),
    ("TRACE_ENABLE", 30, Kind::Text),
    ("TRACE_ROLL_SIZE", 31, Kind::Number),
    ("TRACE_MAX_LOGS_SIZE", 32, Kind::Number),
    ("TRACE_LOG_GROUP", 33, Kind::Text),
    ("TRACE_FORMAT", 34, Kind::Text),
    ("TRACE_CLOCK_SOURCE", 35, Kind::Text),
    ("TRACE_FILE_IDENTIFIER", 36, Kind::Text),
    ("TRACE_SHARE_AMONG_CLIENT_THREADS", 37, Kind::Text),
    ("TRACE_INITIALIZE_ON_SETUP", 38, Kind::Text),
    ("TRACE_PARTIAL_FILE_SUFFIX", 39, Kind::Text),
    ("KNOB", 40, Kind::Text),
    ("TLS_PLUGIN", 41, Kind::Text),
    ("TLS_CERT_BYTES", 42, Kind::Text),
    ("TLS_CERT_PATH", 43, Kind::Text),
    ("TLS_KEY_BYTES", 45, Kind::Text),
    ("TLS_KEY_PATH", 46, Kind::Text),
    ("TLS_VERIFY_PEERS", 47, Kind::Text),
    ("BUGGIFY_ENABLE", 48, Kind::Text),
    ("BUGGIFY_DISABLE", 49, Kind::Text),
    ("BUGGIFY_SECTION_ACTIVATED_PROBABILITY", 50, Kind::Number),
    ("BUGGIFY_SECTION_FIRED_PROBABILITY", 51, Kind::Number),
    ("TLS_CA_BYTES", 52, Kind::Text),
    ("TLS_CA_PATH", 53, Kind::Text),
    ("TLS_PASSWORD", 54, Kind::Text),
    ("DISABLE_MULTI_VERSION_CLIENT_API", 60, Kind::Text),
    ("CALLBACKS_ON_EXTERNAL_THREADS", 61, Kind::Text),
    ("EXTERNAL_CLIENT_LIBRARY", 62, Kind::Text),
    ("EXTERNAL_CLIENT_DIRECTORY", 63, Kind::Text),
    ("DISABLE_LOCAL_CLIENT", 64, Kind::Text),
    ("CLIENT_THREADS_PER_VERSION", 65, Kind::Number),
    ("FUTURE_VERSION_CLIENT_LIBRARY", 66, Kind::Text),
    ("RETAIN_CLIENT_LIBRARY_COPIES", 67, Kind::Text),
    ("IGNORE_EXTERNAL_CLIENT_FAILURES", 68, Kind::Text),
    ("FAIL_INCOMPATIBLE_CLIENT", 69, Kind::Text),
    ("DISABLE_CLIENT_STATISTICS_LOGGING", 70, Kind::Text),
    ("ENABLE_RUN_LOOP_PROFILING", 71, Kind::Text),
    ("DISABLE_CLIENT_BYPASS", 72, Kind::Text),
    ("CLIENT_BUGGIFY_ENABLE", 80, Kind::Text),
    ("CLIENT_BUGGIFY_DISABLE", 81, Kind::Text),
    (
        "CLIENT_BUGGIFY_SECTION_ACTIVATED_PROBABILITY",
        82,
        Kind::Number,
    ),
    ("CLIENT_BUGGIFY_SECTION_FIRED_PROBABILITY", 83, Kind::Number),
    ("CLIENT_TMP_DIR", 91, Kind::Text),
];

type SelectVersion = unsafe extern "C" fn(c_int, c_int) -> c_int;
type SetOption = unsafe extern "C" fn(c_int, *const u8, c_int) -> c_int;
type Command = unsafe extern "C" fn() -> c_int;
type Describe = unsafe extern "C" fn() -> *const c_char;
type Notice = unsafe extern "C" fn();

#[derive(Clone, Copy)]
struct Controls {
    select: Option<SelectVersion>,
    describe: Option<Describe>,
    use_future: Option<Notice>,
    choose: Option<SetOption>,
    set_up: Option<Command>,
    run: Option<Command>,
    stop: Option<Command>,
}

fn commanded(command: Option<Command>) -> Result<(), ErrorCode> {
    let command = command.ok_or(ErrorCode::UNSUPPORTED_OPERATION)?;
    checked(unsafe { command() })
}

impl Controls {
    fn select(&self, version: c_int) -> Result<(), ErrorCode> {
        let select = self.select.ok_or(ErrorCode::UNSUPPORTED_OPERATION)?;
        checked(unsafe { select(version, version.max(OLDEST_HEADER)) })
    }

    fn choose(&self, chosen: &Chosen) -> Result<(), ErrorCode> {
        let choose = self.choose.ok_or(ErrorCode::UNSUPPORTED_OPERATION)?;
        let (value, length) = chosen.parts();
        checked(unsafe { choose(chosen.code, value, length) })
    }

    fn version(&self) -> String {
        let described = self.describe.map(|describe| unsafe { describe() });
        let described = described.filter(|text| !text.is_null());
        described.map_or_else(
            || "unknown".to_owned(),
            |text| {
                unsafe { CStr::from_ptr(text) }
                    .to_string_lossy()
                    .into_owned()
            },
        )
    }
}

pub struct Client {
    pub api: Api,
    pub origin: Origin,
    pub release: Release,
    version: String,
    thread: usize,
    controls: Option<Controls>,
    met: OnceLock<()>,
}

impl Client {
    pub fn meet<T>(&self, greet: impl FnOnce() -> Result<T, ErrorCode>) {
        let can_forget = self.release.protocol >= FIRST_THAT_FORGETS_CONNECTIONS;
        if can_forget && self.met.get().is_none() {
            match greet() {
                Ok(_) => self.met.set(()).unwrap_or_default(),
                Err(error) => {
                    let failed = Event::new(Severity::Alarm, c"FailedToInitializeExternalClient");
                    let failed = failed
                        .unnamed()
                        .detail(c"LibraryVersion", self.version.clone());
                    tell(failed.detail(c"ErrorCode", i64::from(error.0)));
                }
            }
        }
    }

    pub fn as_library(&self) -> Library {
        Library {
            protocol: self.release.protocol,
            origin: self.origin,
        }
    }

    pub fn described(&self) -> Json {
        let text = |text: &str| Json::Text(text.as_bytes().to_vec());
        Json::object([
            (
                "ProtocolVersion",
                text(&format!("{:x}", self.release.protocol.0)),
            ),
            ("ReleaseVersion", text(&self.release.name)),
            ("ThreadIndex", Json::Integer(self.thread as i128)),
        ])
    }

    fn own() -> Result<Self, ErrorCode> {
        let version = client_version();
        Ok(Self {
            api: Api::OWN,
            origin: Origin::BuiltIn,
            release: Release::read(&version).map_err(|fault| fault.code)?,
            version,
            thread: 0,
            controls: None,
            met: OnceLock::new(),
        })
    }

    fn controls(&self) -> Option<&Controls> {
        self.controls.as_ref()
    }

    fn choose(&self, chosen: &Chosen) -> Result<(), ErrorCode> {
        self.controls()
            .map_or(Ok(()), |controls| controls.choose(chosen))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Promise {
    CurrentVersion,
    FutureVersion,
}

#[derive(Clone)]
struct Candidate {
    path: PathBuf,
    promise: Promise,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tolerance {
    Strict,
    Lenient,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Attitude {
    Patient,
    Failing,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CallbackPlace {
    NetworkThread,
    AnyThread,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TraceNames {
    Distinct,
    Shared,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Environment {
    Unread,
    Read,
}

#[derive(Clone)]
struct Plan {
    libraries: BTreeMap<Vec<u8>, Candidate>,
    built_in: BuiltIn,
    shortcut: Shortcut,
    versions: Versions,
    setup: Setup,
    threads: usize,
    folder: PathBuf,
    copies: Afterlife,
    tolerance: Tolerance,
    attitude: Attitude,
    callbacks: CallbackPlace,
    trace_identifier: String,
    trace_names: TraceNames,
    environment: Environment,
    forwarded: Vec<Chosen>,
}

impl Default for Plan {
    fn default() -> Self {
        Self {
            libraries: BTreeMap::new(),
            built_in: BuiltIn::Enabled,
            shortcut: Shortcut::Allowed,
            versions: Versions::Many,
            setup: Setup::Ahead,
            threads: 0,
            folder: PathBuf::from(TEMPORARY_FOLDER),
            copies: Afterlife::Removed,
            tolerance: Tolerance::Strict,
            attitude: Attitude::Patient,
            callbacks: CallbackPlace::NetworkThread,
            trace_identifier: String::new(),
            trace_names: TraceNames::Distinct,
            environment: Environment::Unread,
            forwarded: Vec::new(),
        }
    }
}

fn path_of(value: Option<&Bytes>) -> Result<PathBuf, ErrorCode> {
    use std::os::unix::ffi::OsStrExt;
    let value = value.ok_or(ErrorCode::INVALID_OPTION_VALUE)?;
    absolute(OsStr::from_bytes(value)).map_err(|_| FILE_NOT_FOUND)
}

fn name_of(path: &Path) -> Vec<u8> {
    path.file_name()
        .map_or_else(Vec::new, |name| name.as_encoded_bytes().to_vec())
}

fn libraries_in(folder: &Path) -> Vec<PathBuf> {
    let extension = OsStr::new(env::consts::DLL_EXTENSION);
    let entries = fs::read_dir(folder).into_iter().flatten();
    entries
        .filter_map(|entry| Some(entry.ok()?.path()))
        .filter(|path| path.extension() == Some(extension))
        .collect()
}

impl Plan {
    fn still_open(&self) -> Result<(), ErrorCode> {
        match self.setup {
            Setup::Ahead => Ok(()),
            Setup::Begun => Err(ErrorCode::INVALID_OPTION),
        }
    }

    fn add(&mut self, path: PathBuf, promise: Promise) {
        self.threads = self.threads.max(1);
        self.libraries
            .entry(name_of(&path))
            .or_insert(Candidate { path, promise });
    }

    fn add_file(&mut self, value: Option<&Bytes>, promise: Promise) -> Result<(), ErrorCode> {
        let path = path_of(value)?;
        let path = path.exists().then_some(path).ok_or(FILE_NOT_FOUND)?;
        self.still_open()?;
        self.add(path, promise);
        Ok(())
    }

    fn add_folder(&mut self, value: Option<&Bytes>) -> Result<(), ErrorCode> {
        let paths = libraries_in(&path_of(value)?);
        self.still_open()?;
        self.threads = self.threads.max(1);
        paths
            .into_iter()
            .for_each(|path| self.add(path, Promise::CurrentVersion));
        Ok(())
    }

    fn refuse_built_in(&mut self) -> Result<(), ErrorCode> {
        self.still_open()?;
        match self.versions {
            Versions::One => Err(ErrorCode::INVALID_OPTION),
            Versions::Many => {
                self.threads = self.threads.max(1);
                self.built_in = BuiltIn::Disabled;
                Ok(())
            }
        }
    }

    fn use_one_version(&mut self) -> Result<(), ErrorCode> {
        self.still_open()?;
        match (self.built_in, self.shortcut) {
            (BuiltIn::Enabled, Shortcut::Allowed) => {
                self.versions = Versions::One;
                Ok(())
            }
            _ => Err(ErrorCode::INVALID_OPTION),
        }
    }

    fn tell_versions(&self, chosen: &Chosen) -> Result<(), ErrorCode> {
        match (self.setup, &chosen.value) {
            (Setup::Begun, Some(_)) => {
                options::own(chosen)?;
                everyone().try_for_each(|client| client.choose(chosen))
            }
            _ => Err(ErrorCode::INTERNAL_ERROR),
        }
    }

    fn serve_another_client(&mut self, chosen: &Chosen) -> Result<(), ErrorCode> {
        match (self.setup, &chosen.value) {
            (Setup::Ahead, None) => {
                self.versions = Versions::One;
                self.environment = Environment::Read;
                options::own(chosen)?;
                serve_multiple_versions()
            }
            _ => Err(ErrorCode::INTERNAL_ERROR),
        }
    }

    fn refuse_one_version(&mut self) -> Result<(), ErrorCode> {
        self.still_open().map_err(|_| ErrorCode::INTERNAL_ERROR)?;
        self.shortcut = Shortcut::Forbidden;
        Ok(())
    }

    fn forward(&mut self, chosen: Chosen) -> Result<(), ErrorCode> {
        options::own(&chosen)?;
        match (self.versions, CREW.get()) {
            (Versions::One, _) => Ok(()),
            (Versions::Many, Some(_)) => everyone().try_for_each(|client| client.choose(&chosen)),
            (Versions::Many, None) => {
                self.forwarded.push(chosen);
                Ok(())
            }
        }
    }

    fn apply(&mut self, chosen: Chosen) -> Result<(), ErrorCode> {
        let progress = Progress {
            versions: self.versions,
            setup: self.setup,
        };
        let value = chosen.value.as_ref();
        let parameter = Parameter(value.map(|value| &value[..]));
        let grant = NetworkGrant::asked(chosen.code, parameter, progress);
        let NetworkGrant { right, amount } = grant.map_err(ErrorCode::from)?;
        match right {
            NetworkRight::Forward => self.forward(chosen),
            NetworkRight::TellVersions => self.tell_versions(&chosen),
            NetworkRight::UseOneVersion => self.use_one_version(),
            NetworkRight::AddLibrary => self.add_file(value, Promise::CurrentVersion),
            NetworkRight::AddFutureLibrary => self.add_file(value, Promise::FutureVersion),
            NetworkRight::AddLibraries => self.add_folder(value),
            NetworkRight::RefuseLocalClient => self.refuse_built_in(),
            NetworkRight::ServeAnotherClient => self.serve_another_client(&chosen),
            NetworkRight::RefuseOneVersion => self.refuse_one_version(),
            NetworkRight::CallBackOnClientThreads => {
                self.still_open()?;
                self.callbacks = CallbackPlace::AnyThread;
                Ok(())
            }
            NetworkRight::UseThreads => {
                self.threads = amount as usize;
                Ok(())
            }
            NetworkRight::KeepCopiesIn => {
                self.folder = path_of(value)?;
                Ok(())
            }
            NetworkRight::NameTraces => {
                let name = value.map(|value| String::from_utf8_lossy(value).into_owned());
                self.trace_identifier = name.unwrap_or_default();
                options::own(&chosen)
            }
            NetworkRight::ShareTraceNames => {
                self.trace_names = TraceNames::Shared;
                Ok(())
            }
            NetworkRight::IgnoreFailures => {
                self.tolerance = Tolerance::Lenient;
                Ok(())
            }
            NetworkRight::FailIncompatible => {
                self.attitude = Attitude::Failing;
                Ok(())
            }
            NetworkRight::RetainCopies => {
                self.copies = Afterlife::Kept;
                Ok(())
            }
        }
    }

    fn apply_variable(&mut self, code: c_int, kind: Kind, text: &[u8]) -> Result<(), ErrorCode> {
        option_values(text, SEPARATOR)?
            .into_iter()
            .try_for_each(|value| {
                let value = match (kind, EnvironmentNumber::from(&value[..])) {
                    (Kind::Text, _) => Ok(value),
                    (Kind::Number, EnvironmentNumber::Whole(number)) => {
                        Ok(Bytes::copy_from_slice(&number.to_le_bytes()))
                    }
                    (Kind::Number, _) => Err(ErrorCode::INVALID_OPTION_VALUE),
                }?;
                self.apply(Chosen::new(code, Some(value)))
            })
    }

    fn read_environment(&mut self) -> Result<(), ErrorCode> {
        match self.environment {
            Environment::Read => Ok(()),
            Environment::Unread => {
                VARIABLES.into_iter().try_for_each(|(name, code, kind)| {
                    let text = env::var_os(format!("{VARIABLE_PREFIX}{name}"));
                    text.map_or(Ok(()), |text| {
                        let applied = self.apply_variable(code, kind, text.as_encoded_bytes());
                        applied.map_err(|_| ENVIRONMENT_OPTION_FAILED)
                    })
                })?;
                self.environment = Environment::Read;
                Ok(())
            }
        }
    }

    fn begin(&mut self) -> Result<Route, ErrorCode> {
        self.read_environment()?;
        if self.setup == Setup::Begun {
            Err(NETWORK_ALREADY_SETUP)
        } else {
            if self.threads > 1 {
                self.refuse_built_in()?;
            }
            self.setup = Setup::Begun;
            let route = Route::choose(self.libraries.len(), self.built_in, self.shortcut)?;
            Ok(match self.versions {
                Versions::One => Route::Direct,
                Versions::Many => route,
            })
        }
    }

    fn tolerance(&self) -> Tolerance {
        match api_version() {
            FIRST_WITH_STRICT_LOADING.. => self.tolerance,
            _ => Tolerance::Lenient,
        }
    }

    fn trace_name(&self, client: &Client) -> String {
        let base = match self.trace_identifier.is_empty() {
            true => process::id().to_string(),
            false => self.trace_identifier.clone(),
        };
        match self.trace_names {
            TraceNames::Shared => base,
            TraceNames::Distinct => client.release.trace_identifier(&base, client.thread),
        }
    }
}

struct Crew {
    route: Route,
    own: Arc<Client>,
    loaded: Vec<Vec<Option<Arc<Client>>>>,
    built_in: BuiltIn,
    threads: usize,
    callbacks: CallbackPlace,
    attitude: Attitude,
    served: AtomicUsize,
}

pub fn everyone() -> impl Iterator<Item = &'static Arc<Client>> {
    let loaded = CREW.get().into_iter().flat_map(|crew| &crew.loaded);
    loaded.flatten().flatten()
}

pub fn route() -> Route {
    CREW.get().map_or(Route::Direct, |crew| crew.route)
}

pub fn callback_place() -> CallbackPlace {
    CREW.get()
        .map_or(CallbackPlace::NetworkThread, |crew| crew.callbacks)
}

pub fn attitude() -> Attitude {
    CREW.get().map_or(Attitude::Patient, |crew| crew.attitude)
}

pub struct Assignment {
    pub own: Arc<Client>,
    pub clients: Vec<Arc<Client>>,
}

pub fn own() -> Option<Arc<Client>> {
    CREW.get().map(|crew| crew.own.clone())
}

pub fn assign() -> Option<Assignment> {
    let crew = CREW.get()?;
    let thread = crew.served.fetch_add(1, Ordering::Relaxed) % crew.threads.max(1);
    let loaded = crew.loaded.iter();
    let loaded = loaded.filter_map(|copies| copies.get(thread).cloned().flatten());
    let own = match crew.built_in {
        BuiltIn::Enabled => Some(crew.own.clone()),
        BuiltIn::Disabled => None,
    };
    Some(Assignment {
        own: crew.own.clone(),
        clients: own.into_iter().chain(loaded).collect(),
    })
}

pub fn configure(code: c_int, value: Option<Bytes>) -> Result<(), ErrorCode> {
    let mut plan = lock(&PLAN);
    let plan = plan.get_or_insert_default();
    if code != EXTERNAL_CLIENT {
        plan.read_environment()?;
    }
    plan.apply(Chosen::new(code, value))
}

fn lament(path: &Path, error: ErrorCode) {
    let failed = Event::new(Severity::Alarm, c"ExternalClientFailure").unnamed();
    let failed = failed.detail(c"LibPath", path.to_string_lossy().into_owned());
    tell(failed.detail(c"ErrorCode", i64::from(error.0)));
}

fn recruited(
    candidate: &Candidate,
    copy: &Path,
    thread: usize,
    plan: &Plan,
) -> Result<Client, ErrorCode> {
    let host = &Offstage;
    let afterlife = match plan.threads {
        ..=1 => Afterlife::Kept,
        _ => plan.copies,
    };
    let library = Loaded::open(host, copy, afterlife).map_err(|fault| fault.code)?;
    let version = api_version();
    let functions = library.functions(host, &candidate.path, version);
    let functions = functions.map_err(|fault| fault.code)?;
    let functions: BTreeMap<&str, *mut c_void> = SYMBOLS
        .iter()
        .map(|symbol| symbol.name)
        .zip(functions)
        .collect();
    let find = |name: &str| {
        let known = functions.get(name).copied();
        known.unwrap_or_else(|| library.symbol(name))
    };
    let controls = unsafe {
        Controls {
            select: function(find("fdb_select_api_version_impl")),
            describe: function(find("fdb_get_client_version")),
            use_future: function(find("fdb_use_future_protocol_version")),
            choose: function(find("fdb_network_set_option")),
            set_up: function(find("fdb_setup_network")),
            run: function(find("fdb_run_network")),
            stop: function(find("fdb_stop_network")),
        }
    };
    controls.select(version)?;
    controls.choose(&Chosen::new(EXTERNAL_CLIENT, None))?;
    if let (Promise::FutureVersion, Some(promise)) = (candidate.promise, controls.use_future) {
        unsafe { promise() };
    }
    let version = controls.version();
    Ok(Client {
        api: Api::found(find),
        origin: Origin::Loaded,
        release: Release::read(&version).map_err(|fault| fault.code)?,
        version,
        thread,
        controls: Some(controls),
        met: OnceLock::new(),
    })
}

pub unsafe fn function<F: Copy>(place: *mut c_void) -> Option<F> {
    (!place.is_null()).then(|| unsafe { std::mem::transmute_copy::<*mut c_void, F>(&place) })
}

fn recruit(candidate: &Candidate, plan: &Plan) -> Result<Vec<Option<Client>>, ErrorCode> {
    let threads = plan.threads.max(1);
    let copies = copies(&Offstage, &candidate.path, threads, &plan.folder);
    let copies = copies.map_err(|fault| fault.code)?.into_iter().enumerate();
    let recruits = copies.map(|(thread, copy)| {
        match (recruited(candidate, &copy, thread, plan), plan.tolerance()) {
            (Ok(client), _) => Ok(Some(client)),
            (Err(ErrorCode::EXTERNAL_CLIENT_ALREADY_LOADED), _) => Ok(None),
            (Err(error), tolerance) => {
                lament(&candidate.path, error);
                match tolerance {
                    Tolerance::Strict => Err(error),
                    Tolerance::Lenient => Ok(None),
                }
            }
        }
    });
    recruits.collect()
}

fn prepare(client: &Client, plan: &Plan, transport: &Chosen) -> Result<(), ErrorCode> {
    plan.forwarded
        .iter()
        .try_for_each(|chosen| client.choose(chosen))?;
    client.choose(transport)?;
    if api_version() >= FIRST_WITH_TRACE_IDENTIFIER {
        let name = Bytes::from(plan.trace_name(client));
        client.choose(&Chosen::new(TRACE_IDENTIFIER, Some(name)))?;
    }
    commanded(client.controls().and_then(|controls| controls.set_up))
}

fn prepared(
    client: Client,
    plan: &Plan,
    transport: &Chosen,
) -> Result<Option<Arc<Client>>, ErrorCode> {
    match (prepare(&client, plan, transport), plan.tolerance()) {
        (Ok(()), _) => Ok(Some(Arc::new(client))),
        (Err(error), tolerance) => {
            lament(Path::new(&client.release.name), error);
            match tolerance {
                Tolerance::Strict => Err(error),
                Tolerance::Lenient => Ok(None),
            }
        }
    }
}

fn crew(plan: &Plan, route: Route) -> Result<Crew, ErrorCode> {
    let loaded = match route {
        Route::Direct => Vec::new(),
        Route::ThroughLibraries => {
            let id = transport_id(fastrand::u32(..), fastrand::u32(..)).to_string();
            let transport = Chosen::new(TRANSPORT_ID, Some(id.into()));
            options::own(&transport)?;
            let recruits: Vec<Vec<Option<Client>>> = plan
                .libraries
                .values()
                .map(|candidate| recruit(candidate, plan))
                .collect::<Result<_, _>>()?;
            let prepared = recruits.into_iter().map(|copies| {
                let copies = copies.into_iter();
                let copies = copies.map(|client| {
                    client.map_or(Ok(None), |client| prepared(client, plan, &transport))
                });
                copies.collect::<Result<Vec<_>, _>>()
            });
            prepared.collect::<Result<Vec<_>, _>>()?
        }
    };
    let is_anyone_there = loaded.iter().flatten().any(Option::is_some);
    match (route, plan.built_in, is_anyone_there) {
        (Route::ThroughLibraries, BuiltIn::Disabled, false) => Err(ALL_EXTERNAL_CLIENTS_FAILED),
        _ => Ok(Crew {
            route,
            own: Arc::new(Client::own()?),
            loaded,
            built_in: plan.built_in,
            threads: plan.threads,
            callbacks: plan.callbacks,
            attitude: plan.attitude,
            served: AtomicUsize::new(0),
        }),
    }
}

pub fn kept(clients: Vec<Arc<Client>>) -> BTreeMap<u64, Arc<Client>> {
    let mut kept: BTreeMap<u64, Arc<Client>> = BTreeMap::new();
    clients.into_iter().for_each(|client| {
        let family = client.release.protocol.family();
        let replaces = kept
            .get(&family)
            .is_none_or(|known| client.as_library().replaces(&known.as_library()));
        if replaces {
            kept.insert(family, client);
        }
    });
    kept
}

fn supported(crew: &Crew) -> String {
    let loaded = crew.loaded.iter();
    let loaded = loaded.filter_map(|copies| copies.first().cloned().flatten());
    let clients: Vec<Arc<Client>> = match crew.built_in {
        BuiltIn::Enabled => {
            let clients = [crew.own.clone()].into_iter().chain(loaded).collect();
            let (own, loaded): (Vec<_>, Vec<_>) = kept(clients)
                .into_values()
                .partition(|client| client.origin == Origin::BuiltIn);
            loaded.into_iter().chain(own).collect()
        }
        BuiltIn::Disabled => loaded.chain([crew.own.clone()]).collect(),
    };
    let versions: Vec<&str> = clients
        .iter()
        .map(|client| client.version.as_str())
        .collect();
    versions.join(";")
}

pub fn set_up() -> Result<(), ErrorCode> {
    let (plan, route) = {
        let mut plan = lock(&PLAN);
        let plan = plan.get_or_insert_default();
        let route = plan.begin()?;
        (plan.clone(), route)
    };
    trace::set_up();
    let crew = crew(&plan, route)?;
    if route == Route::ThroughLibraries {
        serve_multiple_versions()?;
    }
    let versions = Bytes::from(supported(&crew));
    CREW.set(crew).map_err(|_| NETWORK_ALREADY_SETUP)?;
    plan.tell_versions(&Chosen::new(SUPPORTED_VERSIONS, Some(versions)))
}

pub fn start() -> Vec<JoinHandle<()>> {
    let running = everyone().filter_map(|client| {
        let run = client.controls()?.run?;
        let name = client.release.thread_name(client.thread);
        let work = move || {
            let served = checked(unsafe { run() });
            hooks().into_iter().for_each(Hook::run);
            served.unwrap_or_else(|error| {
                let failed = Event::error(c"ExternalRunNetworkError").unnamed();
                tell(failed.detail(c"ErrorCode", i64::from(error.0)));
            });
        };
        Builder::new().name(name).spawn(work).ok()
    });
    running.collect()
}

pub fn stop() -> Result<(), ErrorCode> {
    everyone()
        .try_for_each(|client| commanded(client.controls().and_then(|controls| controls.stop)))
}
