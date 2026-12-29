use std::{cell::RefCell, env, io};

use crustacean_backup::tool::{
    security::{Secret, credentials, secure},
    settings::{Settings, Stop},
};
use crustacean_core::address::{Address, Contact, Ip, Origin};
use crustacean_native_network::{rules::USUAL, station::Native};
use crustacean_reactor::{
    offload::Offload,
    reactor::{Pace, Reactor},
};
use crustacean_runtime::event::Event;
use crustacean_tls::settings::{Settings as Security, Wish};
use crustacean_transport::station::Role;

use crate::{
    journal::LateJournal,
    office::{NativeOffice, VERSION},
    storeroom::Storeroom,
    terminal::SystemTerminal,
};

pub const PORTED_FROM: &str = "5140696da2df47c143ae74c0f4207b65d0d94876";
pub const PACKAGE: &str = "7.3";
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
    pub journal: LateJournal,
    pub office: NativeOffice,
}

pub fn build() -> String {
    format!("{{\n    \"fdb_version\" : \"{VERSION}\",\n    \"git_hash\" : \"{PORTED_FROM}\"\n}}\n")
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

impl Stage {
    pub fn open(
        settings: &Settings,
        security: Security,
        agent_proxy: Option<String>,
    ) -> io::Result<Self> {
        let journal = LateJournal::default();
        let reactor = Reactor::new(Pace::default(), journal.clone())?;
        let network = Native::open(reactor.clone(), Role::Client, NOWHERE, USUAL, security);
        let offload = Offload::with_threads(THREADS, reactor.bell())?;
        let host = network.station().clone();
        let environment = env::var_os(CREDENTIALS_VARIABLE).unwrap_or_default();
        let credentials = credentials(settings, &environment.to_string_lossy());
        let storeroom = Storeroom::open(host.clone(), offload, agent_proxy, credentials);
        let office = NativeOffice::new(
            network,
            host.clone(),
            storeroom,
            journal.clone(),
            settings.clone(),
        );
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
            .detail(c"Version", VERSION)
            .detail(c"PackageName", PACKAGE)
            .detail(c"CommandLine", command_line.to_owned())
    }
}
