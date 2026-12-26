use std::{
    cell::Cell, ffi::c_void, fs::OpenOptions, io::Write, os::unix::fs::OpenOptionsExt, path::Path,
    ptr::NonNull, rc::Rc,
};

use crustacean_backup::{
    file::{depot::Shop, submission::Place},
    layers::{merging::members_of, report::Vitals},
    tool::{
        assignment::{Assignment, Halt},
        choices::Choice,
        console::{Console, Terminal},
        files::{
            conversion::Conversion,
            converting::{ConvertKnobs, convert},
            inspecting::Inspector,
            inspection::Search,
        },
        front::{Errand, Exit, Front},
        manual::{Manual, Release},
        office::{Office, OfficeKnobs, Requests},
        program::Action,
        security::{Secret, credentials, secure},
        settings::Settings,
    },
    uid::Uid,
};
use crustacean_core::error::ErrorCode;
use crustacean_encryption::json::Json;
use crustacean_exported::exported;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    container::{FlowCalendar, FlowShelf, RawShelf},
    database::{FlowDatabase, RawDatabase},
    file_agency::RawPlace,
    file_backup::{FlowDepot, PlaceTexts, explained, lossy},
    flow::{Outcome, RawCompletion, RawOperation, Text, fetched, finished},
    host::FlowHost,
    memory::Items,
    replica::FlowMirror,
    task_bucket::RawBucket,
};

const MOST_BYTES: u64 = 64 * 1024 * 1024;
const CREDENTIALS_VARIABLE: &str = "FDB_BLOB_CREDENTIALS";
const PLATFORM: Fault = Fault::genuine(ErrorCode(1500));

#[repr(C)]
pub struct RawDesk {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawRelease {
    package: Items<u8>,
    version: Items<u8>,
    source: Items<u8>,
    build: Items<u8>,
    cluster_file: Items<u8>,
    time_format: Items<u8>,
    url_forms: Items<Items<u8>>,
    protocol: u64,
    interval_seconds: i64,
    versions_per_second: i64,
}

#[repr(C)]
struct RawVitals {
    main_thread_seconds: f64,
    process_seconds: f64,
    memory: i64,
    resident: i64,
    tasks: i64,
    process: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
enum Gear {
    Crash,
    Trace,
    TraceDirectory,
    TraceFormat,
    TraceGroup,
    Memory,
    VirtualMemory,
    Knob,
    Locality,
    Credentials,
    AgentProxy,
    Proxy,
}

#[repr(C)]
pub struct RawGear {
    gear: Gear,
    name: Items<u8>,
    text: Items<u8>,
    number: i64,
}

type Equip = extern "C-unwind" fn(*mut RawDesk, RawGear);

unsafe extern "C-unwind" {
    fn crustacean_unique_id() -> Uid;
    fn crustacean_tool_agent_id() -> Uid;
    fn crustacean_tool_knobs() -> OfficeKnobs;
    fn crustacean_tool_time_format() -> *mut c_void;
    fn crustacean_tool_trace(desk: *mut RawDesk);
    fn crustacean_tool_connect(path: Items<u8>) -> Outcome;
    fn crustacean_tool_join(
        desk: *mut RawDesk,
        path: Items<u8>,
        reason: *mut *mut c_void,
    ) -> *mut RawDatabase;
    fn crustacean_tool_protect(secret: Secret, value: Items<u8>) -> Outcome;
    fn crustacean_tool_files() -> RawBucket;
    fn crustacean_tool_mirror(source: *mut RawDatabase) -> RawBucket;
    fn crustacean_tool_open(place: RawPlace) -> Outcome;
    fn crustacean_tool_opening_error() -> *mut c_void;
    fn crustacean_tool_create(shelf: *mut RawShelf) -> *mut RawOperation;
    fn crustacean_tool_delete(shelf: *mut RawShelf, deleted: *mut i32) -> *mut RawOperation;
    fn crustacean_tool_list(place: RawPlace) -> *mut RawOperation;
    fn crustacean_tool_address(database: *mut RawDatabase) -> Outcome;
    fn crustacean_tool_vitals() -> RawVitals;
    fn crustacean_tool_version() -> *mut c_void;
    fn crustacean_tool_locality(database: *mut RawDatabase) -> *mut c_void;
    fn crustacean_tool_requests() -> Requests;
}

#[derive(Clone, Copy)]
struct FlowTerminal;

fn write(mut stream: impl Write, line: &str) {
    let written = stream.write_all(line.as_bytes());
    written.and_then(|()| stream.flush()).unwrap_or_default();
}

impl Console for FlowTerminal {
    fn say(&self, line: &str) {
        write(std::io::stdout(), line);
    }

    fn complain(&self, line: &str) {
        write(std::io::stderr(), line);
    }

    fn reason(&self, fault: Fault) -> String {
        explained(fault)
    }
}

impl Terminal for FlowTerminal {
    fn read(&self, path: &str) -> Result<Vec<u8>, Fault> {
        let bytes = std::fs::metadata(path).map_err(|_| Fault::MISSING)?.len();
        match bytes <= MOST_BYTES {
            true => std::fs::read(path).map_err(|_| Fault::IO),
            false => Err(Fault::IO),
        }
    }
}

#[derive(Clone)]
struct FlowOffice {
    host: FlowHost,
    desk: *mut RawDesk,
}

impl Office for FlowOffice {
    type Host = FlowHost;
    type Database = FlowDatabase;
    type Depot = FlowDepot;
    type Mirror = FlowMirror;
    type Shelf = FlowShelf;
    type Calendar = FlowCalendar;
    type Terminal = FlowTerminal;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn terminal(&self) -> &FlowTerminal {
        &FlowTerminal
    }

    fn calendar(&self) -> FlowCalendar {
        FlowCalendar {
            versions_per_second: self.knobs().versions_per_second,
        }
    }

    fn time_format(&self) -> String {
        lossy(unsafe { crustacean_tool_time_format() })
    }

    fn knobs(&self) -> OfficeKnobs {
        unsafe { crustacean_tool_knobs() }
    }

    fn unique_id(&self) -> Uid {
        unsafe { crustacean_unique_id() }
    }

    fn agent_id(&self) -> Uid {
        unsafe { crustacean_tool_agent_id() }
    }

    fn trace(&self) {
        unsafe { crustacean_tool_trace(self.desk) };
    }

    fn has_file(&self, path: &str) -> bool {
        Path::new(path).exists()
    }

    fn save(&self, path: &str, contents: &[u8]) -> Result<(), Fault> {
        let folder = Path::new(path).parent();
        let folder = folder.filter(|folder| !folder.is_dir());
        folder
            .map_or(Ok(()), std::fs::create_dir_all)
            .map_err(|_| PLATFORM)?;
        let refused = |kind| {
            self.host.report(
                Event::error(kind)
                    .unnamed()
                    .detail(c"File", path.to_string()),
            );
            PLATFORM
        };
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path)
            .map_err(|_| refused(c"OpenLocalFileFailed"))?;
        file.write_all(contents)
            .map_err(|_| refused(c"WriteLocalFileFailed"))?;
        self.host.report(
            Event::info(c"WriteLocalFile")
                .unnamed()
                .detail(c"Name", path.to_string())
                .detail(c"Len", contents.len()),
        );
        Ok(())
    }

    fn connect(&self, cluster_file: &str) -> Result<FlowDatabase, Fault> {
        let opened = unsafe { crustacean_tool_connect(cluster_file.as_bytes().into()) }.result()?;
        NonNull::new(opened as *mut RawDatabase)
            .map(|database| unsafe { FlowDatabase::adopted(database) })
            .ok_or_else(|| Fault::violated("an opened database is allocated"))
    }

    fn join(&self, cluster_file: &str) -> Result<FlowDatabase, String> {
        let mut reason = std::ptr::null_mut();
        let path = cluster_file.as_bytes().into();
        let joined = unsafe { crustacean_tool_join(self.desk, path, &raw mut reason) };
        NonNull::new(joined)
            .map(|database| unsafe { FlowDatabase::adopted(database) })
            .ok_or_else(|| lossy(reason))
    }

    fn files(&self) -> Shop<FlowDepot> {
        FlowDepot::open(unsafe { crustacean_tool_files().open() }.0)
    }

    fn mirror(&self, source: &FlowDatabase) -> Shop<FlowMirror> {
        FlowMirror::open(unsafe { crustacean_tool_mirror(source.raw()).open() }.0)
    }

    fn open(&self, place: &Place) -> Result<FlowShelf, Fault> {
        let texts = PlaceTexts::from(place);
        let opened = unsafe { crustacean_tool_open(texts.raw(place)) }.result()?;
        Ok(unsafe { FlowShelf::adopted(opened as *mut RawShelf) })
    }

    fn opening_error(&self) -> String {
        lossy(unsafe { crustacean_tool_opening_error() })
    }

    fn create(&self, shelf: &FlowShelf) -> Operation<()> {
        finished(unsafe { crustacean_tool_create(shelf.raw()) })
    }

    fn delete(&self, shelf: &FlowShelf, deleted: Rc<Cell<i32>>) -> Operation<()> {
        let deleting = unsafe { crustacean_tool_delete(shelf.raw(), deleted.as_ptr()) };
        finished(deleting)
            .inspect(move |_| drop(deleted))
            .boxed_local()
    }

    fn containers(&self, place: &Place) -> Operation<Vec<String>> {
        let texts = PlaceTexts::from(place);
        fetched(unsafe { crustacean_tool_list(texts.raw(place)) })
            .map_ok(|listed| {
                let listed = String::from_utf8_lossy(&listed);
                listed.lines().map(String::from).collect()
            })
            .boxed_local()
    }

    fn address_towards(&self, database: &FlowDatabase) -> Result<String, Fault> {
        let address = unsafe { crustacean_tool_address(database.raw()) }.result()?;
        Ok(lossy(address as *mut c_void))
    }

    fn vitals(&self, database: &FlowDatabase, address: &str) -> Vitals {
        let vitals = unsafe { crustacean_tool_vitals() };
        let locality = Text::received(unsafe { crustacean_tool_locality(database.raw()) }).to_vec();
        Vitals {
            build: lossy(unsafe { crustacean_tool_version() }),
            memory: vitals.memory,
            resident: vitals.resident,
            main_thread_seconds: vitals.main_thread_seconds,
            process_seconds: vitals.process_seconds,
            tasks: vitals.tasks,
            process: vitals.process,
            locality: Json::Object(members_of(&locality).unwrap_or_default()),
            address: address.into(),
        }
    }

    fn requests(&self) -> Requests {
        unsafe { crustacean_tool_requests() }
    }
}

unsafe fn owned(text: &Items<u8>) -> String {
    String::from_utf8_lossy(unsafe { text.as_slice() }).into_owned()
}

impl RawRelease {
    unsafe fn manual(&self) -> Manual {
        unsafe {
            let forms = self.url_forms.as_slice().iter();
            Manual {
                release: Release {
                    package: owned(&self.package),
                    version: owned(&self.version),
                    source: owned(&self.source),
                    protocol: self.protocol,
                    build: owned(&self.build),
                },
                cluster_file: owned(&self.cluster_file),
                time_format: owned(&self.time_format),
                interval_seconds: self.interval_seconds,
                url_forms: forms.map(|form| owned(form)).collect(),
            }
        }
    }
}

fn secured(settings: &Settings) -> i32 {
    let apply = |secret, value: &str| {
        unsafe { crustacean_tool_protect(secret, value.as_bytes().into()) }.finished()
    };
    i32::from(secure(settings, &FlowTerminal, apply).is_ok())
}

struct Outfit {
    desk: *mut RawDesk,
    equip: Equip,
}

impl Outfit {
    fn give(&self, gear: Gear, name: &str, text: &str, number: i64) {
        let raw = RawGear {
            gear,
            name: name.as_bytes().into(),
            text: text.as_bytes().into(),
            number,
        };
        (self.equip)(self.desk, raw);
    }

    fn give_everything(&self, settings: &Settings, proxy: Gear) {
        [(Choice::Crash, Gear::Crash), (Choice::Trace, Gear::Trace)]
            .into_iter()
            .filter(|(choice, _)| settings.has(*choice))
            .for_each(|(_, gear)| self.give(gear, "", "", 1));
        [
            (Choice::TraceDirectory, Gear::TraceDirectory),
            (Choice::TraceFormat, Gear::TraceFormat),
            (Choice::TraceGroup, Gear::TraceGroup),
        ]
        .into_iter()
        .filter_map(|(choice, gear)| settings.text(choice).map(|text| (gear, text)))
        .for_each(|(gear, text)| self.give(gear, "", text, 0));
        [
            (Choice::Memory, Gear::Memory),
            (Choice::VirtualMemory, Gear::VirtualMemory),
        ]
        .into_iter()
        .filter_map(|(choice, gear)| settings.number(choice).map(|number| (gear, number)))
        .for_each(|(gear, number)| self.give(gear, "", "", number));
        let knobs = settings.knobs.iter().map(|knob| (Gear::Knob, knob));
        let localities = settings.localities.iter();
        knobs
            .chain(localities.map(|locality| (Gear::Locality, locality)))
            .for_each(|(gear, named)| self.give(gear, &named.name, &named.value, 0));
        let environment = std::env::var_os(CREDENTIALS_VARIABLE).unwrap_or_default();
        credentials(settings, &environment.to_string_lossy())
            .iter()
            .for_each(|path| self.give(Gear::Credentials, "", path, 0));
        settings
            .proxy
            .iter()
            .for_each(|named| self.give(proxy, "", named.text(), 0));
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tool_receive(
    words: Items<Items<u8>>,
    release: RawRelease,
    status: *mut i32,
) -> *mut c_void {
    let manual = unsafe { release.manual() };
    let front = Front {
        terminal: &FlowTerminal,
        manual: &manual,
        versions_per_second: release.versions_per_second,
    };
    let words = unsafe { words.as_slice() }.iter();
    let words: Vec<String> = words.map(|word| unsafe { owned(word) }).collect();
    let (name, words) = words
        .split_first()
        .map_or(("", &[][..]), |(name, words)| (name.as_str(), words));
    match front.receive(name, words) {
        Ok(errand) => Box::into_raw(Box::new(errand)).cast(),
        Err(exit) => {
            unsafe { status.write(exit.code()) };
            std::ptr::null_mut()
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tool_equip(
    errand: *const c_void,
    desk: *mut RawDesk,
    equip: Equip,
) {
    let errand = unsafe { &*errand.cast::<Errand>() };
    let proxy = match errand.action {
        Action::RunBackupAgent => Gear::AgentProxy,
        _ => Gear::Proxy,
    };
    Outfit { desk, equip }.give_everything(&errand.settings, proxy);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tool_secure(errand: *const c_void) -> i32 {
    secured(&unsafe { &*errand.cast::<Errand>() }.settings)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tool_prepare(
    errand: *mut c_void,
    desk: *mut RawDesk,
) -> Outcome {
    let errand = *unsafe { Box::from_raw(errand.cast::<Errand>()) };
    let office = FlowOffice {
        host: FlowHost { id: [0; 2] },
        desk,
    };
    match Assignment::prepare(office, errand) {
        Ok(assignment) => Ok(Box::into_raw(Box::new(assignment)) as u64),
        Err(Halt::Refused) => Ok(0),
        Err(Halt::Failed(fault)) => Err(fault),
    }
    .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tool_perform(
    assignment: *mut c_void,
    completion: RawCompletion,
) -> u64 {
    let assignment = unsafe { Box::from_raw(assignment.cast::<Assignment<FlowOffice>>()) };
    completion.run(async move { assignment.run().await })
}

enum FileErrand {
    Convert(Conversion),
    Inspect(Search),
}

impl FileErrand {
    fn settings(&self) -> &Settings {
        match self {
            Self::Convert(conversion) => &conversion.settings,
            Self::Inspect(search) => &search.inspection.settings,
        }
    }

    fn container(&self) -> &str {
        match self {
            Self::Convert(conversion) => conversion.container(),
            Self::Inspect(search) => search.container(),
        }
    }
}

struct FileAssignment {
    office: FlowOffice,
    errand: FileErrand,
    shelf: <FlowOffice as Office>::Shelf,
}

impl FileAssignment {
    fn prepare(office: FlowOffice, errand: FileErrand) -> Result<Self, Fault> {
        let shelf = office.open(&Place {
            url: errand.container().to_string().into(),
            proxy: None,
            key_file: None,
        })?;
        Ok(Self {
            office,
            errand,
            shelf,
        })
    }

    async fn run(self, knobs: ConvertKnobs) -> Result<(), Fault> {
        let (office, shelf) = (&self.office, &self.shelf);
        match &self.errand {
            FileErrand::Convert(conversion) => convert(office, shelf, conversion, &knobs).await,
            FileErrand::Inspect(search) => {
                let inspector = Inspector::new(office, shelf, search, knobs.versions_per_hash);
                inspector.run().await
            }
        }
    }
}

unsafe fn received<T>(
    words: Items<Items<u8>>,
    build: Items<u8>,
    status: *mut i32,
    receive: impl FnOnce(&str, Vec<String>) -> Result<T, Exit>,
    errand: impl FnOnce(T) -> FileErrand,
) -> *mut c_void {
    let build = unsafe { owned(&build) };
    let words = unsafe { words.as_slice() }.iter().skip(1);
    let words = words.map(|word| unsafe { owned(word) }).collect();
    match receive(&build, words).map(errand) {
        Ok(errand) => Box::into_raw(Box::new(errand)).cast(),
        Err(exit) => {
            unsafe { status.write(exit.code()) };
            std::ptr::null_mut()
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_converter_receive(
    words: Items<Items<u8>>,
    build: Items<u8>,
    status: *mut i32,
) -> *mut c_void {
    let receive = |build: &str, words| Conversion::receive(&FlowTerminal, build, words);
    unsafe { received(words, build, status, receive, FileErrand::Convert) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_decoder_receive(
    words: Items<Items<u8>>,
    build: Items<u8>,
    status: *mut i32,
) -> *mut c_void {
    let receive = |build: &str, words| Search::receive(&FlowTerminal, build, words);
    unsafe { received(words, build, status, receive, FileErrand::Inspect) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_files_equip(
    errand: *const c_void,
    desk: *mut RawDesk,
    equip: Equip,
) {
    let errand = unsafe { &*errand.cast::<FileErrand>() };
    Outfit { desk, equip }.give_everything(errand.settings(), Gear::Proxy);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_files_secure(errand: *const c_void) -> i32 {
    secured(unsafe { &*errand.cast::<FileErrand>() }.settings())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_files_prepare(
    errand: *mut c_void,
    desk: *mut RawDesk,
) -> Outcome {
    let errand = *unsafe { Box::from_raw(errand.cast::<FileErrand>()) };
    let office = FlowOffice {
        host: FlowHost { id: [0; 2] },
        desk,
    };
    FileAssignment::prepare(office, errand)
        .map(|assignment| Box::into_raw(Box::new(assignment)) as u64)
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_files_perform(
    assignment: *mut c_void,
    knobs: ConvertKnobs,
    completion: RawCompletion,
) -> u64 {
    let assignment = unsafe { Box::from_raw(assignment.cast::<FileAssignment>()) };
    completion.run(assignment.run(knobs))
}
