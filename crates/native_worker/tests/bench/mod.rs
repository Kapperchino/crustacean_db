#![allow(dead_code)]

use std::{net::TcpListener, rc::Rc};

use crustacean_core::address::{Address, Contact};
use crustacean_knobs::book::Knobs;
use crustacean_native_coordinator::{
    audience::{Elected, Foyer},
    watch::Nominees,
};
use crustacean_native_database::database::NativeDatabase;
use crustacean_native_network::{
    cluster::Cluster,
    service::{Place, Remote},
    socket::wire::contact,
    station::{Native, NativeNetwork},
};
use crustacean_reactor::{
    journal::Journal,
    reactor::{Pace, Reactor},
};
use crustacean_runtime::{
    event::{Event, Severity},
    tasks::TaskId,
    trigger::Watched,
};
use crustacean_tls::settings::Settings;
use crustacean_transport::{entrance::Entrance, station::Role};
use crustacean_wire::{
    address::RequestStream,
    interface::{
        database_info::{ServerDbInfo, ServerDbInfoRequest},
        worker::{ControllerInterface, GetWorkersRequest, WorkerDetails, WorkerInterface},
    },
    packet::decode,
    uid::Uid,
};

use crate::town::{self, Program, Town, eventually};

const HEADER: usize = 8;
pub const PROXIES: usize = 2;

pub struct Quiet;

impl Journal for Quiet {
    fn notices(&self, _severity: Severity) -> bool {
        false
    }

    fn write(&self, _time: f64, _event: Event) {}

    fn flush(&self, _time: f64) {}
}

fn free_contact() -> Contact {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    Contact {
        primary: town::place(port).parse::<Address>().unwrap(),
        secondary: None,
    }
}

pub fn place(stream: &RequestStream) -> Place {
    Place {
        contact: contact(stream.endpoint.addresses.clone()),
        token: stream.endpoint.token,
    }
}

pub struct Bench {
    pub network: NativeNetwork,
    pub proxies: Vec<NativeNetwork>,
    pub information: ServerDbInfo,
    pub workers: Vec<WorkerInterface>,
    pub details: Vec<WorkerDetails>,
    pub controller: ControllerInterface,
}

async fn elected(network: &NativeNetwork, cluster: Cluster) -> ControllerInterface {
    let foyer = Rc::new(Foyer {
        notice: Watched::new(None),
        leader: Watched::new(None),
        network: network.clone(),
    });
    let _watching = TaskId::spawn(Nominees::of(&cluster, &foyer).watch(), |_| {});
    while foyer.leader.get().is_none() {
        foyer.leader.next_change().await.unwrap();
    }
    let Elected(leader) = foyer.leader.get().unwrap();
    decode(leader.information.slice(HEADER..)).unwrap()
}

pub fn with_server<T: 'static>(
    town: &Town,
    work: impl AsyncFnOnce(NativeDatabase, NativeNetwork) -> T + 'static,
) -> T {
    let reactor = Reactor::new(Pace::default(), Quiet).unwrap();
    let nowhere = Contact {
        primary: "127.0.0.1:1".parse().unwrap(),
        secondary: None,
    };
    let network = Native::open(
        reactor.clone(),
        Role::Client,
        nowhere,
        &Knobs::default(),
        Settings::default(),
    );
    let own = free_contact();
    let server = Native::open(
        reactor.clone(),
        Role::Server,
        own,
        &Knobs::default(),
        Settings::default(),
    );
    let _listening = TaskId::spawn(Entrance(server.clone()).listen(own.primary), |_| {});
    let database = NativeDatabase::open(&network, town.folder.join("fdb.cluster")).unwrap();
    let (visited, served) = (database.clone(), server.clone());
    let outcome = reactor.block_on(async move { Ok(work(visited, served).await) });
    database.close();
    network.station().close();
    server.station().close();
    outcome.unwrap().unwrap()
}

pub fn with_database<T: 'static>(
    town: &Town,
    work: impl AsyncFnOnce(NativeDatabase) -> T + 'static,
) -> T {
    with_server(town, async move |database, _| work(database).await)
}

pub fn visit<T: 'static>(
    town: &Town,
    members: &[usize],
    work: impl AsyncFnOnce(Bench) -> T + 'static,
) -> T {
    let reactor = Reactor::new(Pace::default(), Quiet).unwrap();
    let connection = std::fs::read_to_string(town.folder.join("fdb.cluster")).unwrap();
    let cluster: Cluster = connection.parse().unwrap();
    let ports: Vec<u16> = members.iter().map(|at| town.members[*at].port).collect();
    let opened = reactor.clone();
    let visit = async move { Ok(work(Bench::open(&opened, cluster, ports).await).await) };
    reactor.block_on(visit).unwrap().unwrap()
}

impl Bench {
    async fn open(reactor: &Reactor, cluster: Cluster, ports: Vec<u16>) -> Self {
        let network = |_| {
            Native::open(
                reactor.clone(),
                Role::Client,
                free_contact(),
                &Knobs::default(),
                Settings::default(),
            )
        };
        let proxies: Vec<NativeNetwork> = (0..PROXIES).map(network).collect();
        let network = network(PROXIES);
        let controller = elected(&network, cluster).await;
        let information: Remote<ServerDbInfoRequest> =
            Remote::at(&network, place(&controller.get_database_info));
        let information = information
            .ask(|reply| ServerDbInfoRequest {
                known: Uid::default(),
                reply,
            })
            .await
            .unwrap();
        let workers: Remote<GetWorkersRequest> =
            Remote::at(&network, place(&controller.get_workers));
        let workers = workers.ask(|reply| GetWorkersRequest { flags: 0, reply });
        let workers = workers.await.unwrap().workers;
        let found = ports.iter().map(|port| {
            let mut workers = workers.iter();
            let found = workers
                .find(|details| place(&details.worker.resolver).contact.primary.port == *port);
            found.unwrap().worker.clone()
        });
        Self {
            workers: found.collect(),
            details: workers,
            controller,
            network: network.clone(),
            proxies,
            information,
        }
    }
}

pub fn two_workers(second: Program) -> (Town, Vec<usize>) {
    let mut town = Town::found(&["unset"]);
    let members = vec![
        town.join(Program::Original, "coordinator"),
        town.join(second, "coordinator"),
    ];
    eventually(60, "both workers", || {
        let status = town.status();
        let listed = members.iter().filter_map(|at| town.listed(&status, *at));
        (listed.count() == members.len()).then_some(())
    });
    (town, members)
}
