use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bytes::{Buf, Bytes};
use crustacean_core::{address::Contact, error::ErrorCode, version::Version};
use crustacean_native_network::{
    cluster::Cluster,
    service::{Asked, Inbox, Interface, Place},
    socket::wire::{contact, network_address},
    station::{Native, NativeNetwork},
};
use crustacean_runtime::{
    fault::Fault, host::Operation, priority::Priority, tasks::TaskId, trigger::Watched,
};
use crustacean_transport::station::Station;
use crustacean_wire::{
    address::{AddressList, Endpoint, RequestStream},
    domain::Flag,
    interface::{
        cluster::ClientWorkerInterface,
        common::{LocalityData, LocalityEntry, Void},
        configuration::{BroadcastInterface, KnobClassSet},
        worker::{
            ControllerInterface, DatabaseInfoRequest, EventFields, EventLogRequest, FailureWatch,
            MissedEndpoints, PriorityInfo, ProcessClass, RegisterWorkerReply,
            RegisterWorkerRequest, TesterInterface, WorkerInterface,
        },
    },
    packet::decode,
    uid::Uid,
};
use crustacean_worker::{
    registration::{ClusterFile, DatabaseInfo, Desk, DiskFiles, Particulars, Registration},
    relay::{Answer, Endpoint as Recipient, Post, Relay},
};
use futures::{FutureExt, future::pending, try_join};

use crate::{audience::Foyer, watch::Nominees};

const COORDINATOR_CLASS: i16 = 13;
const COMMAND_LINE: i16 = 0;
const UNSET_FITNESS: u8 = 2;
const UNKNOWN_DATACENTER: u8 = 3;
const UNKNOWN_CONTROLLER_TIMEOUT: f64 = 10.0;
const SEND_AMOUNT: usize = 5;
const MOST_FAILURE_WATCHES: usize = 250;
const VERSION: usize = 8;

const OWN_CLASS: ProcessClass = ProcessClass {
    class: COORDINATOR_CLASS,
    source: COMMAND_LINE,
};

struct Dossier {
    network: NativeNetwork,
    foyer: Rc<Foyer>,
    worker: WorkerInterface,
    broadcasts: BroadcastInterface,
    generation: Cell<i64>,
    informed_by: Cell<Uid>,
    reply: RefCell<Option<RegisterWorkerReply>>,
}

#[derive(Clone)]
struct Introduction(Rc<Dossier>);

pub fn stream(own: Contact) -> impl Fn(Uid) -> RequestStream {
    move |token| RequestStream {
        endpoint: Endpoint {
            addresses: AddressList {
                primary: network_address(own.primary),
                secondary: own.secondary.map(network_address),
            },
            token,
        },
    }
}

impl Dossier {
    fn controller(&self) -> Option<(Uid, ControllerInterface)> {
        let elected = self.foyer.leader.get()?;
        let mut information = elected.0.information;
        information.advance(VERSION.min(information.len()));
        let interface: ControllerInterface = decode(information).ok()?;
        Some((interface.client.open_database.endpoint.token, interface))
    }
}

impl Desk for Introduction {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.network.station()
    }

    fn cluster_file(&self) -> Operation<ClusterFile> {
        async { Ok(ClusterFile::Matches) }.boxed_local()
    }

    fn prepare(&self, generation: i64, _: &ClusterFile) {
        self.0.generation.set(generation);
    }

    fn controller(&self) -> Option<Uid> {
        self.0.controller().map(|(id, _)| id)
    }

    fn particulars(&self) -> Particulars {
        Particulars {
            informed_by: self.0.informed_by.get(),
            disk_files: DiskFiles::Recovered,
            cluster: None,
        }
    }

    fn register(&self, database_info: DatabaseInfo) -> Operation<()> {
        let dossier = self.0.clone();
        async move {
            let (_, controller) = dossier.controller().ok_or(Fault::INTERNAL)?;
            let place = dossier.network.station().place(&controller.register_worker);
            let controller = Interface::at(&dossier.network, place);
            let request = |reply| RegisterWorkerRequest {
                worker: dossier.worker.clone(),
                initial_class: OWN_CLASS,
                class: OWN_CLASS,
                priority: PriorityInfo {
                    class_fitness: UNSET_FITNESS,
                    is_excluded: Flag::Off,
                    datacenter_fitness: UNKNOWN_DATACENTER,
                },
                generation: dossier.generation.get(),
                distributor: None,
                ratekeeper: None,
                blob_manager: None,
                blob_migrator: None,
                encrypt_key_proxy: None,
                consistency_scan: None,
                issues: Vec::new(),
                incompatible_peers: Vec::new(),
                reply,
                degraded: Flag::Off,
                last_seen_knobs: Some(Version::default()),
                knob_classes: Some(KnobClassSet {
                    classes: Vec::new(),
                }),
                wants_database_info: match database_info {
                    DatabaseInfo::Wanted => Flag::On,
                    DatabaseInfo::Held => Flag::Off,
                },
                recovered_disk_files: Flag::On,
                broadcasts: dossier.broadcasts.clone(),
                cluster: None,
            };
            match controller.insist(0, request).await {
                Ok(reply) => {
                    dossier.reply.replace(Some(reply.answer));
                    Ok(())
                }
                Err(_) => pending().await,
            }
        }
        .boxed_local()
    }

    fn accept(&self) -> String {
        let reply = self.0.reply.take();
        reply.map_or_else(String::new, |reply| reply.class.class.to_string())
    }

    fn changed(&self) -> Operation<()> {
        self.0.foyer.leader.next_change().boxed_local()
    }
}

struct Messenger {
    network: NativeNetwork,
    information: Bytes,
}

fn endpoint(recipient: &Recipient) -> Endpoint {
    Endpoint {
        addresses: AddressList {
            primary: network_address(recipient.contact.primary),
            secondary: recipient.contact.secondary.map(network_address),
        },
        token: recipient.token,
    }
}

fn recipient(endpoint: Endpoint) -> Recipient {
    Recipient {
        contact: contact(endpoint.addresses),
        token: endpoint.token,
    }
}

impl Post for Messenger {
    fn forward(&self, recipient: &Recipient, followers: &[Recipient]) -> Operation<Answer> {
        let place = Place {
            contact: recipient.contact.facing(&self.network.station().contact()),
            token: recipient.token,
        };
        let (network, information) = (self.network.clone(), self.information.clone());
        let followers: Vec<Endpoint> = followers.iter().map(endpoint).collect();
        async move {
            let worker = Interface::at(&network, place);
            let request = |reply| DatabaseInfoRequest {
                information,
                recipients: followers,
                reply,
            };
            let missed = worker.attempt(0, request).await;
            Ok(missed.map_or(Answer::Unreachable, |missed| {
                let missed = missed.endpoints.into_iter();
                Answer::Missed(missed.map(self::recipient).collect())
            }))
        }
        .boxed_local()
    }
}

struct Doors {
    failures: Inbox<FailureWatch>,
    information: Inbox<DatabaseInfoRequest>,
    events: Inbox<EventLogRequest>,
}

impl Doors {
    fn open(network: &NativeNetwork) -> Self {
        let priority = Priority::DEFAULT_ENDPOINT;
        Self {
            failures: Inbox::open(network, priority),
            information: Inbox::open(network, priority),
            events: Inbox::open(network, priority),
        }
    }

    fn worker(
        &self,
        host: &Native,
        own: Contact,
        stream: impl Fn(Uid) -> RequestStream,
    ) -> WorkerInterface {
        let unused = || stream(Uid::random().as_stream());
        let entry = |key: &'static str, value: String| LocalityEntry {
            key: Bytes::from_static(key.as_bytes()),
            value: Some(value.into()),
        };
        let place = own.primary.ip.to_string();
        WorkerInterface {
            client: ClientWorkerInterface {
                reboot: unused(),
                profiler: unused(),
                set_failure_injection: unused(),
            },
            locality: LocalityData {
                entries: vec![
                    entry("machineid", place.clone()),
                    entry("processid", host.random_id().to_string()),
                    entry("zoneid", place),
                ],
            },
            log: unused(),
            sequencer: unused(),
            commit_proxy: unused(),
            grv_proxy: unused(),
            data_distributor: unused(),
            ratekeeper: unused(),
            blob_manager: unused(),
            blob_worker: unused(),
            consistency_scan: unused(),
            blob_migrator: unused(),
            resolver: unused(),
            storage: unused(),
            log_router: unused(),
            debug_ping: unused(),
            coordination_ping: unused(),
            wait_failure: stream(self.failures.token()),
            metrics_rate: unused(),
            event_log: stream(self.events.token()),
            trace_batch: unused(),
            tester: TesterInterface {
                recruitments: unused(),
            },
            disk_stores: unused(),
            execute: unused(),
            snapshot: unused(),
            backup: unused(),
            encrypt_key_proxy: unused(),
            database_info: stream(self.information.token()),
        }
    }
}

async fn stay_alive(failures: Inbox<FailureWatch>) -> Result<(), Fault> {
    let mut watching = VecDeque::new();
    loop {
        watching.push_back(failures.next().await?.caller);
        let released = (watching.len() > MOST_FAILURE_WATCHES).then(|| watching.pop_front());
        if let Some(released) = released.flatten() {
            released.answer(Ok(Void {}));
        }
    }
}

async fn relay_information(
    dossier: Rc<Dossier>,
    information: Inbox<DatabaseInfoRequest>,
) -> Result<(), Fault> {
    loop {
        let Asked { request, caller } = information.next().await?;
        let informed_by = dossier.controller().map(|(id, _)| id);
        dossier.informed_by.set(informed_by.unwrap_or_default());
        let relay = Relay {
            post: Messenger {
                network: dossier.network.clone(),
                information: request.information,
            },
            recipients: request.recipients.into_iter().map(recipient).collect(),
            behind: None,
            amount: SEND_AMOUNT,
        };
        TaskId::spawn(relay.run(), move |missed| {
            let endpoints = |missed: Vec<Recipient>| missed.iter().map(endpoint).collect();
            caller.answer(match missed {
                Ok(missed) => Ok(MissedEndpoints {
                    endpoints: endpoints(missed),
                }),
                Err(_) => Err(ErrorCode::BROKEN_PROMISE),
            });
        });
    }
}

async fn tell_events(events: Inbox<EventLogRequest>) -> Result<(), Fault> {
    loop {
        let asked = events.next().await?;
        asked.caller.answer(Ok(EventFields { fields: Vec::new() }));
    }
}

async fn follow_elections(cluster: Cluster, foyer: Rc<Foyer>) -> Result<(), Fault> {
    let mut cluster = cluster;
    loop {
        Nominees::of(&cluster, &foyer).watch().await?;
        let redirection = foyer.notice.get().and_then(|notice| notice.redirection);
        let text = redirection.unwrap_or_default();
        cluster = String::from_utf8_lossy(&text)
            .parse()
            .map_err(|_| Fault::genuine(ErrorCode::CONNECTION_STRING_INVALID))?;
    }
}

pub async fn introduce(
    network: NativeNetwork,
    cluster: Cluster,
    own: Contact,
    broadcasts: BroadcastInterface,
) -> Result<(), Fault> {
    let foyer = Rc::new(Foyer {
        notice: Watched::new(None),
        leader: Watched::new(None),
        network: network.clone(),
    });
    let doors = Doors::open(&network);
    let dossier = Rc::new(Dossier {
        worker: doors.worker(network.station(), own, stream(own)),
        network,
        foyer: foyer.clone(),
        broadcasts,
        generation: Cell::default(),
        informed_by: Cell::default(),
        reply: RefCell::default(),
    });
    let registration = Registration::new(Introduction(dossier.clone()), UNKNOWN_CONTROLLER_TIMEOUT);
    try_join!(
        follow_elections(cluster, foyer),
        registration.run(),
        stay_alive(doors.failures),
        relay_information(dossier, doors.information),
        tell_events(doors.events),
    )
    .map(drop)
}
