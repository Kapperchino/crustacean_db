use std::{env, fs, path::PathBuf};

use crustacean_core::address::{Address, Contact};
use crustacean_event_log::{
    format::Format,
    log::{EventLog, Settings},
};
use crustacean_knobs::book::Knobs;
use crustacean_native_coordinator::coordinator::Coordinator;
use crustacean_native_files::disk::Disk;
use crustacean_native_network::{cluster::Cluster, station::Native};
use crustacean_reactor::reactor::{Pace, Reactor};
use crustacean_runtime::event::Severity;
use crustacean_tls::settings::Settings as Security;
use crustacean_transport::station::Role;

const USAGE: &str = "crustacean-coordinator <cluster file> <address> <folder>";
const LOG_ROLL: usize = 10 << 20;
const LOG_LIMIT: u64 = 100 << 20;

struct Order {
    cluster: Cluster,
    address: Address,
    folder: PathBuf,
}

impl Order {
    fn read(arguments: &[String]) -> Option<Self> {
        let [file, address, folder] = arguments else {
            None?
        };
        Some(Self {
            cluster: fs::read_to_string(file).ok()?.parse().ok()?,
            address: address.parse().ok()?,
            folder: PathBuf::from(folder),
        })
    }

    fn carry_out(self) {
        let Self {
            cluster,
            address,
            folder,
        } = self;
        fs::create_dir_all(&folder).unwrap();
        let log = EventLog::open(Settings {
            directory: folder.clone(),
            base: "coordinator".to_owned(),
            address: Some(address),
            identifier: None,
            group: "default".to_owned(),
            format: Format::Xml,
            least_severity: Severity::Info,
            roll_bytes: LOG_ROLL,
            most_bytes: LOG_LIMIT,
            partial_suffix: String::new(),
        });
        let reactor = Reactor::new(Pace::default(), log.unwrap()).unwrap();
        let own = Contact {
            primary: address,
            secondary: None,
        };
        let coordinator = Coordinator {
            network: Native::open(
                reactor.clone(),
                Role::Server,
                own,
                &Knobs::default(),
                Security::default(),
            ),
            disk: Disk::new(reactor.clone()).unwrap(),
            folder,
            cluster,
            address,
        };
        let outcome = reactor.block_on(coordinator.run()).unwrap();
        println!("the coordinator stopped: {outcome:?}");
    }
}

fn main() {
    let arguments: Vec<String> = env::args().skip(1).collect();
    match Order::read(&arguments) {
        Some(order) => order.carry_out(),
        None => println!("{USAGE}"),
    }
}
