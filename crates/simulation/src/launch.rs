use std::ffi::c_void;

use crustacean_core::address::{Address, Ip, Origin, PRIVATE};
use crustacean_exported::exported;
use crustacean_launch::{
    addresses::{Coordinators, Doorway, Surroundings, doorways},
    folder::{Disk, Encryption, Folder, Prepared, Unprepared},
    manual::{Audience, Release, teaser, usage},
    role::Role,
    settings::{Connection, Environment, Figures, Settings, Step, Topic},
    stop::{Hint, Stop},
};
use crustacean_runtime::{event::Event, fault::Fault, host::Host};

use crate::{
    file_backup::{explained, lossy},
    flow::Outcome,
    host::FlowHost,
    memory::Items,
    warden::RawAddress,
};

type Names = extern "C-unwind" fn(*mut c_void, Items<u8>);

#[repr(C)]
pub struct RawDesk {
    opaque: [u8; 0],
}

#[derive(Clone, Copy)]
#[repr(i32)]
enum Ending {
    Fine,
    Refused,
}

unsafe extern "C-unwind" {
    fn crustacean_launch_say(text: Items<u8>);
    fn crustacean_launch_complain(text: Items<u8>);
    fn crustacean_launch_leave(ending: Ending) -> !;
    fn crustacean_launch_probes(name: Items<u8>);
    fn crustacean_launch_take(
        desk: *mut RawDesk,
        topic: Topic,
        name: Items<u8>,
        value: Items<u8>,
    ) -> Outcome;
    fn crustacean_launch_connect(
        desk: *mut RawDesk,
        connection: Connection,
        seed: Items<u8>,
    ) -> Outcome;
    fn crustacean_launch_cluster_key(desk: *mut RawDesk) -> *mut c_void;
    fn crustacean_launch_own_address(desk: *mut RawDesk, address: *mut RawAddress) -> Outcome;
    fn crustacean_launch_resolve(
        desk: *mut RawDesk,
        hostname: Items<u8>,
        address: *mut RawAddress,
    ) -> i32;
    fn crustacean_launch_protocol() -> u64;
    fn crustacean_launch_open(desk: *mut RawDesk, public: RawAddress, listened: RawAddress);
    fn crustacean_launch_folders(path: Items<u8>, names: *mut c_void, add: Names) -> Outcome;
    fn crustacean_launch_files(path: Items<u8>, names: *mut c_void, add: Names) -> Outcome;
    fn crustacean_launch_absolute(path: Items<u8>) -> Outcome;
    fn crustacean_launch_erase(path: Items<u8>) -> Outcome;
    fn crustacean_launch_create(path: Items<u8>) -> Outcome;
    fn crustacean_launch_delete(path: Items<u8>) -> Outcome;
    fn crustacean_launch_rename(from: Items<u8>, to: Items<u8>) -> Outcome;
}

#[repr(C)]
pub struct RawRelease {
    package: Items<u8>,
    version: Items<u8>,
    source: Items<u8>,
    build: Items<u8>,
    cluster_file: Items<u8>,
}

struct Edition {
    package: String,
    version: String,
    source: String,
    build: String,
    cluster_file: String,
}

impl From<RawRelease> for Edition {
    fn from(raw: RawRelease) -> Self {
        Self {
            package: owned(&raw.package),
            version: owned(&raw.version),
            source: owned(&raw.source),
            build: owned(&raw.build),
            cluster_file: owned(&raw.cluster_file),
        }
    }
}

pub struct Launch {
    desk: *mut RawDesk,
    program: String,
    edition: Edition,
    settings: Settings,
}

fn owned(text: &Items<u8>) -> String {
    String::from_utf8_lossy(unsafe { text.as_slice() }).into_owned()
}

fn say(text: &str) {
    unsafe { crustacean_launch_say(text.as_bytes().into()) };
}

fn complain(text: &str) {
    unsafe { crustacean_launch_complain(text.as_bytes().into()) };
}

fn leave(ending: Ending) -> ! {
    unsafe { crustacean_launch_leave(ending) }
}

impl Edition {
    fn usage(&self, program: &str, audience: Audience) -> String {
        let release = Release {
            package: &self.package,
            version: &self.version,
            cluster_file: &self.cluster_file,
        };
        usage(&release, program, audience)
    }

    fn description(&self) -> String {
        let Self {
            package,
            version,
            source,
            ..
        } = self;
        let protocol = unsafe { crustacean_launch_protocol() };
        format!(
            "FoundationDB {package} (v{version})\nsource version {source}\nprotocol {protocol:x}\n"
        )
    }
}

fn give_up(program: &str, edition: &Edition, stop: Stop) -> ! {
    let ending = match stop {
        Stop::Usage => {
            say(&edition.usage(program, Audience::Everyone));
            Ending::Refused
        }
        Stop::Help => {
            say(&edition.usage(program, Audience::Everyone));
            Ending::Fine
        }
        Stop::DeveloperHelp => {
            say(&edition.usage(program, Audience::Developers));
            Ending::Fine
        }
        Stop::Version => {
            say(&edition.description());
            Ending::Fine
        }
        Stop::BuildFlags => {
            say(&edition.build);
            Ending::Fine
        }
        Stop::CodeProbes(name) => {
            unsafe { crustacean_launch_probes(name.as_bytes().into()) };
            Ending::Fine
        }
        Stop::Unstartable(complaint) => {
            say(&complaint);
            Ending::Refused
        }
        Stop::Refused { complaint, hint } => {
            complain(&complaint);
            complain(&match hint {
                Hint::Given => teaser(program),
                Hint::Omitted => String::new(),
            });
            Ending::Refused
        }
    };
    leave(ending)
}

fn take(desk: *mut RawDesk, step: &Step) -> Result<(), Fault> {
    let Step { topic, name, value } = step;
    match topic {
        Topic::Say => {
            say(value);
            Ok(())
        }
        Topic::Complain => {
            complain(value);
            Ok(())
        }
        _ => {
            let (name, value) = (name.as_bytes().into(), value.as_bytes().into());
            unsafe { crustacean_launch_take(desk, *topic, name, value) }.finished()
        }
    }
}

impl Surroundings for Launch {
    fn own_ip(&self) -> Result<Ip, String> {
        self.own_address().map_err(explained)
    }

    fn resolve(&self, hostname: &str) -> Option<Address> {
        let mut found = RawAddress::from(NOWHERE);
        let hostname = hostname.as_bytes().into();
        let is_found = unsafe { crustacean_launch_resolve(self.desk, hostname, &raw mut found) };
        (is_found != 0).then(|| found.into())
    }
}

const NOWHERE: Address = Address {
    flags: 0,
    ip: Ip::Four(0),
    port: 0,
    origin: Origin::Literal,
};

impl Launch {
    fn begin(
        desk: *mut RawDesk,
        words: Vec<String>,
        edition: Edition,
        seed: u32,
    ) -> Result<Self, Fault> {
        let mut words = words.into_iter();
        let program = words.next().unwrap_or_default();
        let reading = Settings::read(words.collect(), seed, Environment::current());
        let mut launch = Self {
            desk,
            program,
            edition,
            settings: reading.settings,
        };
        launch.follow(&launch.settings.steps)?;
        match reading.stop {
            Some(stop) => launch.stop(stop),
            None => launch.connect(),
        }?;
        let cluster_key = launch.cluster_key();
        let settled = launch.settings.settle(cluster_key.as_deref());
        let steps = settled.unwrap_or_else(|stop| launch.stop(stop));
        launch.follow(&steps)?;
        Ok(launch)
    }

    fn stop(&self, stop: Stop) -> ! {
        give_up(&self.program, &self.edition, stop)
    }

    fn follow(&self, steps: &[Step]) -> Result<(), Fault> {
        steps.iter().try_for_each(|step| take(self.desk, step))
    }

    fn connect(&self) -> Result<(), Fault> {
        let connection = self.settings.connection();
        let seed = self.settings.seed().as_bytes().into();
        unsafe { crustacean_launch_connect(self.desk, connection, seed) }.finished()
    }

    fn cluster_key(&self) -> Option<String> {
        let is_needed = self.settings.figures.role == Role::ChangeClusterKey;
        is_needed.then(|| lossy(unsafe { crustacean_launch_cluster_key(self.desk) }))
    }

    fn own_address(&self) -> Result<Ip, Fault> {
        let mut found = RawAddress::from(NOWHERE);
        unsafe { crustacean_launch_own_address(self.desk, &raw mut found) }.finished()?;
        Ok(Address::from(found).ip)
    }

    fn open(&self, doorway: Doorway) {
        let Doorway { public, listened } = doorway;
        unsafe { crustacean_launch_open(self.desk, public.into(), listened.into()) };
    }

    fn open_doorways(&self, coordinators: &Coordinators) -> Result<(), Fault> {
        let Settings {
            public,
            listened,
            figures,
            ..
        } = &self.settings;
        let doorways = doorways(self, coordinators, public, listened);
        let doorways = doorways.unwrap_or_else(|stop| self.stop(stop));
        doorways.into_iter().for_each(|doorway| self.open(doorway));
        match (figures.role.checks_consistency(), public.is_empty()) {
            (false, _) => Ok(()),
            (true, false) => self.stop(Stop::misused(
                "ERROR: Public address cannot be specified for consistency check processes\n",
            )),
            (true, true) => {
                let public = Address {
                    flags: PRIVATE,
                    ip: self.own_address()?,
                    port: std::process::id() as u16,
                    origin: Origin::Literal,
                };
                self.open(Doorway {
                    public,
                    listened: NOWHERE,
                });
                Ok(())
            }
        }
    }
}

struct FlowDisk;

extern "C-unwind" fn keep(names: *mut c_void, name: Items<u8>) {
    unsafe { &mut *names.cast::<Vec<String>>() }.push(owned(&name));
}

fn listed(list: impl FnOnce(*mut c_void) -> Outcome) -> Result<Vec<String>, Fault> {
    let mut names = Vec::<String>::new();
    list((&raw mut names).cast()).finished()?;
    Ok(names)
}

impl Disk for FlowDisk {
    fn folders(&self, path: &str) -> Result<Vec<String>, Fault> {
        listed(|names| unsafe { crustacean_launch_folders(path.as_bytes().into(), names, keep) })
    }

    fn files(&self, path: &str) -> Result<Vec<String>, Fault> {
        listed(|names| unsafe { crustacean_launch_files(path.as_bytes().into(), names, keep) })
    }

    fn absolute(&self, path: &str) -> Result<String, Fault> {
        let absolute = unsafe { crustacean_launch_absolute(path.as_bytes().into()) }.result()?;
        Ok(lossy(absolute as *mut c_void))
    }

    fn erase(&self, path: &str) -> Result<(), Fault> {
        unsafe { crustacean_launch_erase(path.as_bytes().into()) }.finished()
    }

    fn create(&self, path: &str) -> Result<(), Fault> {
        unsafe { crustacean_launch_create(path.as_bytes().into()) }.finished()
    }

    fn delete(&self, path: &str) -> Result<(), Fault> {
        unsafe { crustacean_launch_delete(path.as_bytes().into()) }.finished()
    }

    fn rename(&self, from: &str, to: &str) -> Result<(), Fault> {
        let (from, to) = (from.as_bytes().into(), to.as_bytes().into());
        unsafe { crustacean_launch_rename(from, to) }.finished()
    }

    fn record(&self, event: Event) {
        FlowHost { id: [0; 2] }.report(event.unnamed());
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_launch_begin(
    desk: *mut RawDesk,
    words: Items<Items<u8>>,
    release: RawRelease,
    seed: u32,
) -> Outcome {
    let words = unsafe { words.as_slice() }.iter().map(owned).collect();
    let launch = Launch::begin(desk, words, release.into(), seed);
    launch
        .map(|launch| Box::into_raw(Box::new(launch)) as u64)
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_launch_figures(launch: *const Launch) -> Figures {
    unsafe { &*launch }.settings.figures
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_launch_doorways(
    launch: *const Launch,
    addresses: Items<RawAddress>,
    hostnames: Items<Items<u8>>,
) -> Outcome {
    let coordinators = unsafe {
        Coordinators {
            addresses: addresses.to_vec().into_iter().map(Address::from).collect(),
            hostnames: hostnames.as_slice().iter().map(owned).collect(),
        }
    };
    unsafe { &*launch }.open_doorways(&coordinators).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_launch_check_memory(launch: *const Launch, cache: i64) {
    let launch = unsafe { &*launch };
    let checked = launch.settings.check_memory(cache);
    checked.unwrap_or_else(|stop| launch.stop(stop));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_launch_prepare(
    launch: *const Launch,
    path: Items<u8>,
    key_file: Items<u8>,
    usual: Encryption,
    prepared: *mut Prepared,
) -> Outcome {
    let launch = unsafe { &*launch };
    let folder = Folder {
        disk: &FlowDisk,
        path: &owned(&path),
        key_file: &owned(&key_file),
    };
    let restarting = launch.settings.figures.restarting;
    match folder.prepare(restarting, usual) {
        Ok(ready) => {
            unsafe { prepared.write(ready) };
            Ok(())
        }
        Err(Unprepared::Failed(fault)) => Err(fault),
        Err(Unprepared::Refused(stop)) => launch.stop(stop),
    }
    .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_launch_drop(launch: *mut Launch) {
    drop(unsafe { Box::from_raw(launch) });
}
