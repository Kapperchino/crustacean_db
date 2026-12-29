use std::{
    cell::{Cell, RefCell},
    fs::{self, OpenOptions},
    io::Write,
    net::{IpAddr, SocketAddr, UdpSocket},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    process,
    rc::Rc,
};

use crustacean_backup::{
    container::{
        describing::{NONE, describe},
        place::{Threshold, list_places},
    },
    file::{
        depot::{Depth, Shop},
        submission::Place,
    },
    layers::report::Vitals,
    tool::{
        office::{Office, OfficeKnobs, Requests},
        settings::Settings,
    },
    uid::Uid,
};
use crustacean_core::{address::Ip, error::ErrorCode};
use crustacean_encryption::json::Json;
use crustacean_native_database::database::NativeDatabase;
use crustacean_native_network::station::{Native, NativeNetwork};
use crustacean_native_vitals::process::Process;
use crustacean_reactor::offload::Offload;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
};
use futures::{FutureExt, future::ready};

use crate::{
    cluster_file::ClusterFile,
    depot::NativeDepot,
    journal::LateJournal,
    mirror::NativeMirror,
    place::Gate,
    settings::OFFICE,
    shelf::{FolderShelf, random_id},
    terminal::{SystemTerminal, WallCalendar},
};

pub const TIME_FORMAT: &str = "YYYY/MM/DD.HH:MI:SS[+/-]HHMM";
pub const VERSION: &str = "7.3.63";
const PLATFORM: Fault = Fault::genuine(ErrorCode(1500));
const INVALID_URL: Fault = Fault::genuine(ErrorCode(2314));
const LOOKUP_FAILED: Fault = Fault::genuine(ErrorCode(1041));

struct Equipment {
    network: NativeNetwork,
    offload: Offload,
    gate: Gate<Native>,
    journal: LateJournal,
    settings: Settings,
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
        offload: Offload,
        journal: LateJournal,
        settings: Settings,
        agent_proxy: Option<String>,
    ) -> Self {
        Self {
            equipment: Rc::new(Equipment {
                gate: Gate::open(host.clone(), agent_proxy),
                agent: random_id(&host),
                databases: RefCell::default(),
                network,
                offload,
                journal,
                settings,
            }),
            host,
        }
    }

    pub fn close(&self) {
        let databases = self.equipment.databases.take();
        databases.iter().for_each(NativeDatabase::close);
    }

    fn depot(&self) -> Shop<NativeDepot> {
        let equipment = &self.equipment;
        NativeDepot::open(
            self.host.clone(),
            equipment.offload.clone(),
            equipment.gate.clone(),
        )
    }

    fn enter(&self, file: &ClusterFile) -> Result<NativeDatabase, Fault> {
        let database = NativeDatabase::open(&self.equipment.network, file.path.clone())?;
        let databases = &self.equipment.databases;
        databases.borrow_mut().push(database.clone());
        Ok(database)
    }
}

async fn delete(shelf: FolderShelf<Native>, deleted: Rc<Cell<i32>>) -> Result<(), Fault> {
    let description = describe(&shelf, Depth::Surface, NONE).await?;
    let is_backup = !description.snapshots.is_empty() || description.logs.is_some();
    is_backup.then_some(()).ok_or(INVALID_URL)?;
    deleted.set(shelf.erase().await?);
    Ok(())
}

fn source_towards(ip: Ip, port: u16) -> std::io::Result<IpAddr> {
    let target = match ip {
        Ip::Four(four) => IpAddr::from(four.to_be_bytes()),
        Ip::Six(six) => IpAddr::from(six),
    };
    let own = match target {
        IpAddr::V4(_) => "0.0.0.0:0",
        IpAddr::V6(_) => "[::]:0",
    };
    let socket = UdpSocket::bind(own)?;
    socket.connect(SocketAddr::new(target, port))?;
    socket.local_addr().map(|address| address.ip())
}

impl Office for NativeOffice {
    type Host = Native;
    type Database = NativeDatabase;
    type Depot = NativeDepot;
    type Mirror = NativeMirror;
    type Shelf = FolderShelf<Native>;
    type Calendar = WallCalendar;
    type Terminal = SystemTerminal;

    fn host(&self) -> &Native {
        &self.host
    }

    fn terminal(&self) -> &SystemTerminal {
        &SystemTerminal
    }

    fn calendar(&self) -> WallCalendar {
        WallCalendar
    }

    fn time_format(&self) -> String {
        TIME_FORMAT.to_owned()
    }

    fn knobs(&self) -> OfficeKnobs {
        OFFICE
    }

    fn unique_id(&self) -> Uid {
        random_id(&self.host)
    }

    fn agent_id(&self) -> Uid {
        self.equipment.agent
    }

    fn trace(&self) {
        let equipment = &self.equipment;
        let opened = equipment.journal.open(&equipment.settings);
        opened.unwrap_or_else(|error| {
            eprintln!("ERROR: Unable to open trace file: {error}");
        });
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
        self.enter(&ClusterFile::sought(cluster_file))
    }

    fn join(&self, cluster_file: &str) -> Result<NativeDatabase, String> {
        let file = ClusterFile::sought(cluster_file);
        self.enter(&file).map_err(|fault| file.complaint(fault))
    }

    fn files(&self) -> Shop<NativeDepot> {
        self.depot()
    }

    fn mirror(&self, source: &NativeDatabase) -> Shop<NativeMirror> {
        NativeMirror::open(self.host.clone(), source)
    }

    fn open(&self, place: &Place) -> Result<FolderShelf<Native>, Fault> {
        self.depot().depot.shelf(place)
    }

    fn opening_error(&self) -> String {
        self.equipment.gate.refusal()
    }

    fn create(&self, _shelf: &FolderShelf<Native>) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn delete(&self, shelf: &FolderShelf<Native>, deleted: Rc<Cell<i32>>) -> Operation<()> {
        delete(shelf.clone(), deleted).boxed_local()
    }

    fn containers(&self, place: &Place) -> Operation<Vec<String>> {
        let gate = self.equipment.gate.clone();
        let url = String::from_utf8_lossy(&place.url).into_owned();
        async move {
            let declined = "backups in S3 are not available in this program yet";
            list_places(&gate, &url, None, async |_| gate.decline(declined)).await
        }
        .boxed_local()
    }

    fn address_towards(&self, database: &NativeDatabase) -> Result<String, Fault> {
        let coordinators = database.record().cluster().coordinators;
        coordinators
            .iter()
            .find_map(|address| source_towards(address.ip, address.port).ok())
            .map(|address| address.to_string())
            .ok_or(LOOKUP_FAILED)
    }

    fn vitals(&self, _database: &NativeDatabase, address: &str) -> Vitals {
        let process = Process::own();
        let of = |read: fn(&Process) -> f64| process.as_ref().map_or(0.0, read);
        Vitals {
            build: VERSION.to_owned(),
            memory: of(|process| process.virtual_bytes as f64) as i64,
            resident: of(|process| process.resident_bytes as f64) as i64,
            main_thread_seconds: of(|process| process.main_thread_seconds),
            process_seconds: of(|process| process.cpu_seconds),
            tasks: OFFICE.tasks,
            process: process::id().into(),
            locality: Json::Object(Vec::new()),
            address: address.to_owned(),
        }
    }

    fn requests(&self) -> Requests {
        Requests::default()
    }
}
