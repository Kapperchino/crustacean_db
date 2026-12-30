use std::{cell::RefCell, env, io, rc::Rc};

use crustacean_backup::tool::{
    security::{Secret, credentials, secure},
    settings::{Named, Settings, Stop},
};
use crustacean_core::address::{Address, Contact, Ip, Origin};
use crustacean_event_log::log::Settings as LogSettings;
use crustacean_knobs::book::Knobs;
use crustacean_native_database::{
    client_journal::ClientJournal,
    client_log::{API_VERSION, PACKAGE, PORTED_FROM, RELEASE, unix_seconds},
};
use crustacean_native_network::station::Native;
use crustacean_reactor::{
    offload::Offload,
    reactor::{Pace, Reactor},
};
use crustacean_runtime::event::{Event, Length};
use crustacean_tls::settings::{Settings as Security, Wish};
use crustacean_transport::station::Role;

use crate::{
    knobs::Chosen, office::NativeOffice, settings::Tuning, storeroom::Storeroom,
    terminal::SystemTerminal,
};

const LONGEST_COMMAND: i32 = 10_000;
const THREADS: usize = 16;
const CREDENTIALS_VARIABLE: &str = "FDB_BLOB_CREDENTIALS";
const NOWHERE: Contact = Contact {
    primary: Address {
        flags: 0,
        ip: Ip::Four(0),
        port: 0,
        origin: Origin::Literal,
    },
    secondary: None,
};

pub struct Stage {
    pub reactor: Reactor,
    pub host: Native,
    pub journal: ClientJournal,
    pub office: NativeOffice,
}

pub fn build() -> String {
    format!("{{\n    \"fdb_version\" : \"{RELEASE}\",\n    \"git_hash\" : \"{PORTED_FROM}\"\n}}\n")
}

pub fn security(settings: &Settings) -> Result<Security, Stop> {
    let wishes = RefCell::new(Vec::new());
    secure(settings, &SystemTerminal, |secret, text| {
        let wish = match secret {
            Secret::Certificates => Wish::Certificate,
            Secret::Authorities => Wish::Authorities,
            Secret::Password => Wish::Password,
            Secret::Key => Wish::Key,
            Secret::Peers => Wish::Peers,
        };
        wishes.borrow_mut().push((wish, text.to_owned()));
        Ok(())
    })?;
    let wishes = wishes.take();
    let wishes = wishes.iter().map(|(wish, text)| (*wish, text.as_str()));
    Ok(Security::wished(wishes))
}

fn tuning(settings: &Settings) -> Tuning {
    let chosen = Chosen::read(&settings.knobs);
    let tuning = Tuning::from(&chosen);
    let remarks = chosen.refused.iter().cloned().chain(chosen.idle());
    remarks.for_each(|remark| eprintln!("{remark}"));
    tuning
}

fn knobs(settings: &Settings) -> Knobs {
    let given = settings.knobs.iter();
    given.fold(Knobs::default(), |mut knobs, Named { name, value }| {
        let name = name.to_ascii_lowercase().replace('-', "_");
        knobs.turn(&name, value).unwrap_or_default();
        knobs
    })
}

impl Stage {
    pub fn open(
        settings: &Settings,
        security: Security,
        agent_proxy: Option<String>,
        log: Option<LogSettings>,
    ) -> io::Result<Self> {
        let journal = ClientJournal::new(API_VERSION, log);
        let reactor = Reactor::new(Pace::default(), journal.clone())?;
        let network = Native::open(
            reactor.clone(),
            Role::Client,
            NOWHERE,
            &knobs(settings),
            security,
        );
        let offload = Offload::with_threads(THREADS, reactor.bell())?;
        let host = network.station().clone();
        let environment = env::var_os(CREDENTIALS_VARIABLE).unwrap_or_default();
        let credentials = credentials(settings, &environment.to_string_lossy());
        let storeroom = Storeroom::open(
            host.clone(),
            offload,
            agent_proxy,
            credentials,
            Rc::new(tuning(settings)),
        );
        let office = NativeOffice::new(network, host.clone(), storeroom, journal.clone());
        Ok(Self {
            reactor,
            host,
            journal,
            office,
        })
    }

    pub fn started(command_line: &str) -> Event {
        Event::info(c"ProgramStart")
            .detail(c"SourceVersion", PORTED_FROM)
            .detail(c"Version", RELEASE)
            .detail(c"PackageName", PACKAGE)
            .detail(c"ActualTime", unix_seconds())
            .limited_to(Length::AnyWithDetailsUpTo(LONGEST_COMMAND))
            .detail(c"CommandLine", command_line.to_owned())
            .tracked("ProgramStart".to_owned())
    }
}
