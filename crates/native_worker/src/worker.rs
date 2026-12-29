use std::{
    cell::{Cell, OnceCell, RefCell},
    fs,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{address::Address, error::ErrorCode};
use crustacean_event_log::log::EventLog;
use crustacean_native_coordinator::{
    audience::Foyer, knobs::Broadcasts, presence::stream, watch::Nominees,
};
use crustacean_native_files::disk::Disk;
use crustacean_native_network::{cluster::Cluster, station::NativeNetwork};
use crustacean_native_vitals::monitor::{Monitor, Subject};
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Length, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
    promise::Promise,
    trigger::Watched,
};
use crustacean_transport::entrance::Entrance;
use crustacean_wire::interface::common::{LocalityData, LocalityEntry};
use crustacean_worker::{
    identity::process_id,
    registration::Registration,
    role::{Beginning, Role, Trait},
};
use futures::{
    future::{Either, select},
    try_join,
};

use crate::{
    class::Candidacy,
    council::Council,
    doors::Doors,
    folder::DataFolder,
    household::{Household, Reboot},
    knobs,
    log::hiring::NativeLogs,
    machine::MachineId,
    order::Order,
    registration::Introduction,
    storage::hiring::NativeStorage,
    suitability::LogTrial,
};

const UNKNOWN_CONTROLLER_TIMEOUT: f64 = 600.0;
const VERSION: &str = "7.3.63";
const LOGGING_INTERVAL: f64 = 5.0;
const LONGEST_START: i32 = 12_000;
const HEADING: &str =
    "# DO NOT EDIT!\n# This file is auto-generated, it is not to be edited by hand";

pub struct Worker {
    pub order: Order,
    pub network: NativeNetwork,
    pub log: Rc<EventLog>,
    pub folder: DataFolder,
    pub disk: Disk,
}

async fn listen(network: NativeNetwork, address: Address) -> Result<(), Fault> {
    Entrance(network).listen(address).await
}

async fn follow_elections(
    household: Rc<Household>,
    connection: Rc<RefCell<Cluster>>,
) -> Result<(), Fault> {
    if household.class.candidacy() == Candidacy::Late {
        let patience = household.tuning.late_candidacy;
        let host = household.host();
        host.pause(patience, Priority::DEFAULT_DELAY).await?;
    }
    loop {
        let cluster = connection.borrow().clone();
        Nominees::of(&cluster, &household.foyer).watch().await?;
        let redirection = household.foyer.notice.get();
        let text = redirection.and_then(|notice| notice.redirection);
        let moved: Cluster = String::from_utf8_lossy(&text.unwrap_or_default())
            .parse()
            .map_err(|_| Fault::genuine(ErrorCode::CONNECTION_STRING_INVALID))?;
        let contents = format!("{HEADING}\n{moved}\n");
        let written = fs::write(&household.cluster_file, contents);
        written.iter().for_each(|()| {
            let updated = Event::info(c"ClusterFileUpdated")
                .unnamed()
                .detail(c"ConnectionString", moved.to_string());
            household.host().report(updated);
        });
        connection.replace(moved);
    }
}

fn started(order: &Order, folder: &DataFolder) -> Event {
    Event::info(c"ProgramStart")
        .unnamed()
        .limited_to(Length::UpTo(LONGEST_START))
        .detail(c"Version", VERSION)
        .detail(c"PackageName", "native")
        .detail(c"DataFolder", folder.path())
        .detail(c"ClusterFile", order.cluster_file.display().to_string())
        .detail(c"ConnectionString", order.cluster.to_string())
        .detail(c"CommandLine", order.words.join(" "))
        .detail(c"MemoryLimit", order.memory as i64)
        .tracked("ProgramStart".to_owned())
}

fn described(places: &[LocalityEntry]) -> String {
    let described = places.iter().map(|LocalityEntry { key, value }| {
        let value = value.clone().unwrap_or_default();
        format!(
            "{}={}",
            String::from_utf8_lossy(key),
            String::from_utf8_lossy(&value)
        )
    });
    described.collect::<Vec<_>>().join(" ")
}

impl Worker {
    pub async fn run(self) -> Result<Reboot, Fault> {
        let Self {
            order,
            network,
            log,
            folder,
            disk,
        } = self;
        let host = network.station().clone();
        host.report(started(&order, &folder));
        if let MachineId::Invented(id) = order.machine {
            let invented = Event::new(Severity::Alarm, c"MachineIdInvented")
                .unnamed()
                .detail(c"MachineID", id.to_string());
            host.report(invented);
        }
        order.ignored.iter().for_each(|step| {
            let ignored = Event::new(Severity::Alarm, c"OptionIgnored")
                .unnamed()
                .detail(c"Option", format!("{:?}", step.topic))
                .detail(c"Value", step.value.clone());
            host.report(ignored);
        });
        order.tuned.ignored.iter().for_each(|knob| {
            let ignored = Event::new(Severity::Alarm, c"KnobIgnored")
                .unnamed()
                .detail(c"Name", knob.name.clone())
                .detail(c"Value", knob.value.clone());
            host.report(ignored);
        });
        let stores = folder.stores(&host)?;
        let (kept, others): (Vec<_>, Vec<_>) = stores
            .iter()
            .cloned()
            .partition(|store| NativeStorage::keeps(order.company.storage, store));
        if !others.is_empty() && order.company.logs == LogTrial::Refused {
            let foreign = Event::error(c"DataFolderHoldsStores")
                .unnamed()
                .detail(c"DataFolder", folder.path())
                .detail(c"Stores", stores.len())
                .detail(c"First", others[0].file.clone());
            host.report(foreign);
            Err(Fault::genuine(ErrorCode::UNSUPPORTED_OPERATION))?;
        }
        let identity = process_id(host.clone(), folder.clone()).await?;
        let mut places = order.places.clone();
        places.push(LocalityEntry {
            key: Bytes::from_static(b"processid"),
            value: Some(identity.id.to_string().into()),
        });
        places.sort_by(|left, right| left.key.cmp(&right.key));
        let household = Rc::new(Household {
            foyer: Rc::new(Foyer {
                notice: Watched::new(None),
                leader: Watched::new(None),
                network: network.clone(),
            }),
            network: network.clone(),
            log,
            folder,
            cluster_file: order.cluster_file,
            class: order.class,
            company: order.company.clone(),
            memory: order.memory,
            programs: order.programs.clone(),
            locality: LocalityData {
                entries: places.clone(),
            },
            news: Watched::new(None),
            cluster_id: Watched::new(None),
            reboot: Promise::default(),
            crew: Crew::default(),
            roster: RefCell::default(),
            logging_interval: Cell::new(LOGGING_INTERVAL),
            worker: OnceCell::new(),
            tuning: order.tuned.tuning,
            histograms: Rc::default(),
            busyness: Rc::default(),
            ratekeeper: Watched::new(None),
            consistency_scan: Watched::new(None),
            logs: Watched::default(),
            storage: Watched::default(),
            trade: Watched::default(),
        });
        let histograms = household.histograms.clone();
        let interval = household.tuning.histogram_interval;
        household
            .crew
            .add(histograms.log(household.host().clone(), interval));
        let doors = Doors(household.clone());
        let logs = NativeLogs::new(&doors, disk.clone());
        let storage = NativeStorage::new(&doors, disk.clone());
        let worker = doors.open(&logs, &storage);
        let id = Doors::id(&worker);
        household.worker.set(id).unwrap_or_default();
        household.begin(Beginning {
            role: Role::Worker,
            id,
            worker: id,
            origination: "Recruited".to_owned(),
            traits: [
                (c"DataFolder", household.folder.path()),
                (c"Locality", described(&places)),
                (c"StoresPresent", stores.len().to_string()),
            ]
            .map(|(name, value)| Trait {
                name: name.to_owned(),
                value: value.into(),
            })
            .into(),
        });
        storage.restore(kept).await?;
        logs.restore(others).await?;
        let broadcasts = Broadcasts::open(&network, stream(doors.own()));
        let interface = knobs::listen(&doors, &broadcasts);
        let council = Council {
            network: network.clone(),
            disk,
            folder: order.data_folder,
            cluster: order.cluster.clone(),
            broadcasts,
        };
        let connection = Rc::new(RefCell::new(order.cluster));
        let introduction =
            Introduction::new(household.clone(), worker, interface, connection.clone());
        let registration = Registration::new(introduction, UNKNOWN_CONTROLLER_TIMEOUT);
        let rebooted = household.reboot.promised();
        let failure = household.crew.failure();
        let paced = household.clone();
        let subject = Subject {
            version: VERSION,
            locality: household.locality.clone(),
            folder: household.folder.path().into(),
        };
        let monitor = Monitor::new(household.host(), subject, household.busyness.clone());
        let living = async {
            try_join!(
                council.sit(),
                listen(network, order.address),
                follow_elections(household.clone(), connection),
                registration.run(),
                monitor.repeat(move || paced.logging_interval.get()),
                failure,
            )
            .map(drop)
        };
        let outcome = match select(Box::pin(living), rebooted).await {
            Either::Left((ended, _)) => ended.and(Err(Fault::INTERNAL)),
            Either::Right((rebooted, _)) => rebooted,
        };
        outcome.inspect_err(|fault| {
            let ended = Event::new(Severity::Alarm, c"WorkerEnded").unnamed();
            host.report(ended.because(*fault));
        })
    }
}
