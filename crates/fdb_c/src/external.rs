use std::{
    env, fs,
    path::{Path, PathBuf},
    process,
    sync::{Mutex, OnceLock},
};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use libloading::Library;

use crate::{
    convert::lock,
    errors::{ALL_EXTERNAL_CLIENTS_FAILED, FILE_NOT_FOUND, NO_EXTERNAL_CLIENT_PROVIDED, checked},
    options::EXTERNAL_CLIENT,
};

static LIBRARY: OnceLock<Library> = OnceLock::new();
static CLIENTS: Mutex<Clients> = Mutex::new(Clients::new());

type SetOption = unsafe extern "C" fn(i32, *const u8, i32) -> i32;
type SelectVersion = unsafe extern "C" fn(i32, i32) -> i32;
type Command = unsafe extern "C" fn() -> i32;

pub struct Symbol<F> {
    name: &'static str,
    function: OnceLock<Option<F>>,
}

impl<F: Copy> Symbol<F> {
    pub const fn new(name: &'static str) -> Self {
        Self {
            name,
            function: OnceLock::new(),
        }
    }

    pub fn resolve(&self) -> Option<F> {
        LIBRARY.get().and_then(|library| {
            *self
                .function
                .get_or_init(|| unsafe { find(library, self.name) }.ok())
        })
    }
}

unsafe fn find<F: Copy>(library: &Library, name: &str) -> Result<F, ErrorCode> {
    unsafe { library.get::<F>(name.as_bytes()) }
        .map(|symbol| *symbol)
        .map_err(|_| ALL_EXTERNAL_CLIENTS_FAILED)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LocalClient {
    Enabled,
    Disabled,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Copies {
    Removed,
    Retained,
}

pub enum Setting {
    Library(Bytes),
    Directory(Bytes),
    DisableLocalClient,
    ThreadsPerVersion(i64),
    RetainCopies,
}

struct ForwardedOption {
    code: i32,
    value: Bytes,
}

struct Clients {
    libraries: Vec<PathBuf>,
    local: LocalClient,
    copies: Copies,
    forwarded: Vec<ForwardedOption>,
}

impl Clients {
    const fn new() -> Self {
        Self {
            libraries: Vec::new(),
            local: LocalClient::Enabled,
            copies: Copies::Removed,
            forwarded: Vec::new(),
        }
    }

    fn apply(&mut self, setting: Setting) -> Result<(), ErrorCode> {
        match setting {
            Setting::Library(path) => {
                let path = PathBuf::from(String::from_utf8_lossy(&path).into_owned());
                self.libraries
                    .push(path.is_file().then_some(path).ok_or(FILE_NOT_FOUND)?);
            }
            Setting::Directory(path) => {
                let path = String::from_utf8_lossy(&path).into_owned();
                self.libraries.extend(
                    fs::read_dir(path)
                        .map_err(|_| FILE_NOT_FOUND)?
                        .filter_map(|entry| Some(entry.ok()?.path()))
                        .filter(|path| {
                            path.extension()
                                .is_some_and(|extension| extension == env::consts::DLL_EXTENSION)
                        }),
                );
            }
            Setting::DisableLocalClient | Setting::ThreadsPerVersion(2..) => {
                self.local = LocalClient::Disabled;
            }
            Setting::ThreadsPerVersion(_) => (),
            Setting::RetainCopies => self.copies = Copies::Retained,
        }
        Ok(())
    }

    fn load(&self, path: &Path, version: i32) -> Result<Library, ErrorCode> {
        let name = path.file_name().ok_or(FILE_NOT_FOUND)?;
        let copy = env::temp_dir().join(format!(
            "{}-{}-{:016x}",
            name.to_string_lossy(),
            process::id(),
            fastrand::u64(..)
        ));
        fs::copy(path, &copy).map_err(|_| FILE_NOT_FOUND)?;
        let library = unsafe { Library::new(&copy) }.map_err(|_| ALL_EXTERNAL_CLIENTS_FAILED);
        let _ = (self.copies == Copies::Removed).then(|| fs::remove_file(&copy));
        let library = library?;
        unsafe {
            checked(find::<SelectVersion>(
                &library,
                "fdb_select_api_version_impl",
            )?(version, version))?;
            let set_option = find::<SetOption>(&library, "fdb_network_set_option")?;
            checked(set_option(EXTERNAL_CLIENT, std::ptr::null(), 0))?;
            self.forwarded.iter().try_for_each(|option| {
                checked(set_option(
                    option.code,
                    option.value.as_ptr(),
                    option.value.len() as i32,
                ))
            })?;
            checked(find::<Command>(&library, "fdb_setup_network")?())?;
        }
        Ok(library)
    }
}

pub fn unused() -> Vec<PathBuf> {
    let clients = lock(&CLIENTS);
    match clients.local {
        LocalClient::Enabled => clients.libraries.clone(),
        LocalClient::Disabled => Vec::new(),
    }
}

pub fn configure(setting: Setting) -> Result<(), ErrorCode> {
    lock(&CLIENTS).apply(setting)
}

pub fn forward(code: i32, value: Bytes) -> Result<(), ErrorCode> {
    static SET_OPTION: Symbol<SetOption> = Symbol::new("fdb_network_set_option");
    match SET_OPTION.resolve() {
        Some(set_option) => {
            checked(unsafe { set_option(code, value.as_ptr(), value.len() as i32) })
        }
        None => {
            lock(&CLIENTS)
                .forwarded
                .push(ForwardedOption { code, value });
            Ok(())
        }
    }
}

pub fn run_network() -> Result<(), ErrorCode> {
    static RUN: Symbol<Command> = Symbol::new("fdb_run_network");
    call(&RUN)
}

pub fn stop_network() -> Result<(), ErrorCode> {
    static STOP: Symbol<Command> = Symbol::new("fdb_stop_network");
    call(&STOP)
}

fn call(command: &Symbol<Command>) -> Result<(), ErrorCode> {
    checked(unsafe { command.resolve().ok_or(ALL_EXTERNAL_CLIENTS_FAILED)?() })
}

pub enum Selected {
    Local,
    External,
}

pub fn select(version: i32) -> Result<Selected, ErrorCode> {
    let clients = lock(&CLIENTS);
    match (clients.local, clients.libraries.is_empty()) {
        (LocalClient::Enabled, _) => Ok(Selected::Local),
        (LocalClient::Disabled, true) => Err(NO_EXTERNAL_CLIENT_PROVIDED),
        (LocalClient::Disabled, false) => clients
            .libraries
            .iter()
            .find_map(|path| clients.load(path, version).ok())
            .and_then(|library| LIBRARY.set(library).ok())
            .map(|_| Selected::External)
            .ok_or(ALL_EXTERNAL_CLIENTS_FAILED),
    }
}
