use std::{
    cell::{Cell, RefCell},
    fs::{self, OpenOptions},
    io::{self, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    process,
    rc::Rc,
};

use crustacean_backup::{
    file::{depot::Shop, submission::Place},
    layers::report::Vitals,
    tool::{
        files::converting::ConvertKnobs,
        office::{Office, OfficeKnobs, Requests},
    },
    uid::Uid,
};
use crustacean_core::error::ErrorCode;
use crustacean_encryption::json::Json;
use crustacean_native_database::{
    client_journal::ClientJournal, client_log::RELEASE, cluster_file::ClusterFile,
    database::NativeDatabase,
};
use crustacean_native_network::station::{Native, NativeNetwork};
use crustacean_native_vitals::process::Process;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
};
use futures::FutureExt;

use crate::{
    depot::NativeDepot,
    mirror::NativeMirror,
    settings::Tuning,
    shelf::random_id,
    shelves::NativeShelf,
    storeroom::Storeroom,
    terminal::{SystemTerminal, WallCalendar},
};

pub const TIME_FORMAT: &str = "YYYY/MM/DD.HH:MI:SS[+/-]HHMM";
const PLATFORM: Fault = Fault::genuine(ErrorCode(1500));
const LOOKUP_FAILED: Fault = Fault::genuine(ErrorCode(1041));

struct Equipment {
    network: NativeNetwork,
    storeroom: Storeroom,
    journal: ClientJournal,
    agent: Uid,
    databases: RefCell<Vec<NativeDatabase>>,
}

#[derive(Clone)]
pub struct NativeOffice {
    host: Native,
    equipment: Rc<Equipment>,
}

impl NativeOffice {
    pub fn new(
        network: NativeNetwork,
        host: Native,
        storeroom: Storeroom,
        journal: ClientJournal,
    ) -> Self {
        Self {
            equipment: Rc::new(Equipment {
                agent: random_id(&host),
                databases: RefCell::default(),
                network,
                storeroom,
                journal,
            }),
            host,
        }
    }

    pub fn conversion(&self) -> ConvertKnobs {
        self.tuning().conversion
    }

    pub fn close(&self) {
        let databases = self.equipment.databases.take();
        databases.iter().for_each(NativeDatabase::close);
        self.equipment.journal.close();
    }

    fn depot(&self) -> Shop<NativeDepot> {
        NativeDepot::open(self.host.clone(), self.equipment.storeroom.clone())
    }

    fn tuning(&self) -> &Tuning {
        &self.equipment.storeroom.tuning
    }

    fn enter(&self, file: &ClusterFile) -> Result<NativeDatabase, Fault> {
        let database = NativeDatabase::open_for_system(&self.equipment.network, file.path.clone())?;
        let databases = &self.equipment.databases;
        databases.borrow_mut().push(database.clone());
        let cluster = database.record().cluster();
        opened(self.equipment.journal.open_at(self.host.now(), &cluster));
        Ok(database)
    }
}

fn opened(log: io::Result<()>) {
    log.unwrap_or_else(|error| {
        eprintln!("ERROR: Unable to open trace file: {error}");
    });
}

impl Office for NativeOffice {
    type Host = Native;
    type Database = NativeDatabase;
    type Depot = NativeDepot;
    type Mirror = NativeMirror;
    type Shelf = NativeShelf;
    type Calendar = WallCalendar;
    type Terminal = SystemTerminal;

    fn host(&self) -> &Native {
        &self.host
    }

    fn terminal(&self) -> &SystemTerminal {
        &SystemTerminal
    }

    fn calendar(&self) -> WallCalendar {
        self.equipment.storeroom.calendar()
    }

    fn time_format(&self) -> String {
        TIME_FORMAT.to_owned()
    }

    fn knobs(&self) -> OfficeKnobs {
        self.tuning().office
    }

    fn unique_id(&self) -> Uid {
        random_id(&self.host)
    }

    fn agent_id(&self) -> Uid {
        self.equipment.agent
    }

    fn trace(&self) {
        opened(self.equipment.journal.open());
    }

    fn has_file(&self, path: &str) -> bool {
        Path::new(path).exists()
    }

    fn save(&self, path: &str, contents: &[u8]) -> Result<(), Fault> {
        let folder = Path::new(path).parent();
        let folder = folder.filter(|folder| !folder.is_dir());
        folder
            .map_or(Ok(()), fs::create_dir_all)
            .map_err(|_| PLATFORM)?;
        let refused = |kind| {
            let event = Event::error(kind).unnamed();
            self.host.report(event.detail(c"File", path.to_string()));
            PLATFORM
        };
        let mut options = OpenOptions::new();
        let options = options.write(true).create(true).truncate(true).mode(0o600);
        let mut file = options
            .open(path)
            .map_err(|_| refused(c"OpenLocalFileFailed"))?;
        file.write_all(contents)
            .map_err(|_| refused(c"WriteLocalFileFailed"))
    }

    fn connect(&self, cluster_file: &str) -> Result<NativeDatabase, Fault> {
        self.enter(&ClusterFile::sought(Some(cluster_file)))
    }

    fn join(&self, cluster_file: &str) -> Result<NativeDatabase, String> {
        let file = ClusterFile::sought(Some(cluster_file));
        self.enter(&file).map_err(|fault| file.complaint(fault))
    }

    fn files(&self) -> Shop<NativeDepot> {
        self.depot()
    }

    fn mirror(&self, source: &NativeDatabase) -> Shop<NativeMirror> {
        NativeMirror::open(
            self.host.clone(),
            source,
            self.equipment.storeroom.tuning.clone(),
        )
    }

    fn open(&self, place: &Place) -> Result<NativeShelf, Fault> {
        self.equipment.storeroom.shelf(place)
    }

    fn opening_error(&self) -> String {
        self.equipment.storeroom.refusal()
    }

    fn create(&self, shelf: &NativeShelf) -> Operation<()> {
        shelf.settle()
    }

    fn delete(&self, shelf: &NativeShelf, deleted: Rc<Cell<i32>>) -> Operation<()> {
        shelf.demolish(deleted)
    }

    fn containers(&self, place: &Place) -> Operation<Vec<String>> {
        let storeroom = self.equipment.storeroom.clone();
        storeroom.containers(place.clone()).boxed_local()
    }

    fn address_towards(&self, database: &NativeDatabase) -> Result<String, Fault> {
        let source = database.record().cluster().source_ip();
        source
            .map(|address| address.to_string())
            .ok_or(LOOKUP_FAILED)
    }

    fn vitals(&self, _database: &NativeDatabase, address: &str) -> Vitals {
        let process = Process::own();
        let of = |read: fn(&Process) -> f64| process.as_ref().map_or(0.0, read);
        Vitals {
            build: RELEASE.to_owned(),
            memory: of(|process| process.virtual_bytes as f64) as i64,
            resident: of(|process| process.resident_bytes as f64) as i64,
            main_thread_seconds: of(|process| process.main_thread_seconds),
            process_seconds: of(|process| process.cpu_seconds),
            tasks: self.tuning().office.tasks,
            process: process::id().into(),
            locality: Json::Object(Vec::new()),
            address: address.to_owned(),
        }
    }

    fn requests(&self) -> Requests {
        self.equipment.storeroom.requests()
    }
}
