use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction};
use crustacean_core::{
    address::{Address, Ip},
    error::ErrorCode,
    tag::Locality,
};
use crustacean_native_network::{
    cluster::{Cluster, Coordinator},
    seat::resolve,
    service::{Asked, Interface, Place},
    station::NativeNetwork,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_shard_movement::{
    distribution_switch::{Answer as Switched, Request as Switching},
    identity::Id,
    snapshot::{
        cast::{Address as Site, Calling, Part},
        ledger::Ledger,
        studio::{Consent, Depot, Pops, Snapshot, SnapshotRules, Staff, Studio},
    },
    tuning::Switch,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::Void,
        distributor::DistributorSnapshotRequest,
        log::{TLogDisablePopRequest, TLogEnablePopRequest, TLogInterface},
        worker::{GetWorkersRequest, WorkerInterface, WorkerSnapshotRequest},
    },
};
use futures::{FutureExt, TryFutureExt, future::try_join_all};

use super::{
    charter::Charter,
    database::{MoveDatabase, MoveTransaction},
    mover::Depot as Yard,
    resident::class_name,
    store::{Store, id, uid},
};
use crate::{household::Household, insistence::insist, voice::Voice};

const DATACENTER: &[u8] = b"dcid";

struct Atelier {
    household: Rc<Household>,
    yard: Rc<Yard>,
}

#[derive(Clone)]
pub struct NativeStudio(Rc<Atelier>);

pub type Snapshots = Ledger<NativeStudio>;

fn site(address: &Address) -> Site {
    Site {
        flags: address.flags,
        host: match address.ip {
            Ip::Four(bits) => IpAddr::V4(Ipv4Addr::from_bits(bits)),
            Ip::Six(octets) => IpAddr::V6(Ipv6Addr::from(octets)),
        },
        port: address.port,
    }
}

async fn address_of(network: &NativeNetwork, place: Coordinator) -> Result<Address, Fault> {
    match place {
        Coordinator::Address(address) => Ok(address),
        Coordinator::Name(name) => resolve(network, &name).await,
    }
}

fn role(part: Part) -> &'static [u8] {
    match part {
        Part::Storage => b"storage",
        Part::Log => b"tlog",
        Part::Coordinator => b"coord",
    }
}

fn calling(class: i16) -> Calling {
    let class = crustacean_management::staff::Class {
        kind: class,
        source: 0,
    };
    match class_name(class) {
        "storage" => Calling::Storage,
        "transaction" | "log" => Calling::Log,
        _ => Calling::Other,
    }
}

impl NativeStudio {
    pub fn new(household: &Rc<Household>, yard: &Rc<Yard>) -> Self {
        Self(Rc::new(Atelier {
            household: household.clone(),
            yard: yard.clone(),
        }))
    }

    fn network(&self) -> &NativeNetwork {
        &self.0.household.network
    }
}

impl Hosted for NativeStudio {
    type Host = Voice;

    fn host(&self) -> &Voice {
        self.0.yard.voice()
    }
}

impl Studio for NativeStudio {
    type Database = MoveDatabase;
    type Worker = Rc<WorkerInterface>;
    type Log = Rc<TLogInterface>;

    fn rules(&self) -> &SnapshotRules {
        &self.0.yard.settings().snapshots
    }

    fn switch_distribution(&self, wanted: Switch, snapshot: Id) -> Consent {
        let request = match wanted {
            Switch::On => Switching::TurnOn,
            Switch::Off => Switching::TurnOff,
        };
        let current = self.0.yard.distribution();
        let mut distribution = current.get();
        let answer = distribution.switch(request, snapshot);
        current.set(distribution);
        match answer {
            Switched::Refused => Consent::Refused,
            Switched::Switched => Consent::Granted,
        }
    }

    fn recovery(&self) -> Operation<()> {
        self.0.household.news.next_change().boxed_local()
    }

    fn open_database(&self) -> MoveDatabase {
        self.0.yard.database().clone()
    }

    fn logs(&self) -> Vec<Rc<TLogInterface>> {
        let news = self.0.household.news.get();
        let sets = news.iter().flat_map(|news| &news.0.log_system.log_sets);
        let local =
            sets.filter(|set| set.is_local == Flag::On && set.locality != Locality::SATELLITE);
        let logs = local.flat_map(|set| &set.logs);
        logs.filter_map(|log| log.interface.clone().map(Rc::new))
            .collect()
    }

    fn log_address(&self, log: &Rc<TLogInterface>) -> Site {
        let place = self.network().station().place(&log.peek);
        site(&place.contact.primary)
    }

    fn set_pops(&self, log: &Rc<TLogInterface>, wanted: Pops, snapshot: Id) -> Operation<()> {
        let (network, snapshot) = (self.network().clone(), uid(snapshot));
        let stream = match wanted {
            Pops::Held => log.disable_pop(),
            Pops::Released => log.enable_pop(),
        };
        let log = Interface::at(&network, network.station().place(&stream));
        async move {
            let done: Result<Void, Fault> = match wanted {
                Pops::Held => {
                    log.attempt(0, |reply| TLogDisablePopRequest {
                        snapshot,
                        reply,
                        debug_id: None,
                    })
                    .await
                }
                Pops::Released => {
                    log.attempt(0, |reply| TLogEnablePopRequest {
                        snapshot,
                        reply,
                        debug_id: None,
                    })
                    .await
                }
            };
            done.map(drop)
        }
        .boxed_local()
    }

    fn team_size(&self, transaction: &MoveTransaction) -> Operation<i32> {
        let MoveTransaction(transaction) = transaction.clone();
        let goals = self.0.yard.settings().goals;
        async move {
            transaction.claim(Privilege::ReadSystemKeys)?;
            let charter = Charter::read(&transaction, goals).await?;
            Ok(charter.team_size as i32)
        }
        .boxed_local()
    }

    fn depot(&self, listing: &Bytes) -> Result<Depot, Fault> {
        let store = Store::listed(self.network(), listing)?;
        let place = store.place(&store.interface.get_value);
        Ok(Depot {
            id: id(store.interface.id),
            address: site(&place.contact.primary),
            datacenter: store.datacenter(),
        })
    }

    fn staff(&self) -> Operation<Vec<Staff<Rc<WorkerInterface>>>> {
        let household = self.0.household.clone();
        async move {
            let network = household.network.clone();
            let controller = household
                .controller()
                .ok_or(Fault::genuine(ErrorCode::OPERATION_FAILED))?;
            let place: Place = network.station().place(&controller.get_workers);
            let workers = insist(network.clone(), place, |reply| GetWorkersRequest {
                flags: 0,
                reply,
            });
            let workers = workers.await?.workers.into_iter();
            let staff = workers.map(|details| {
                let contact = network.station().place(&details.worker.log).contact;
                Staff {
                    address: site(&contact.primary),
                    other_address: contact.secondary.as_ref().map(site),
                    calling: calling(details.class.class),
                    worker: Rc::new(details.worker),
                }
            });
            Ok(staff.collect())
        }
        .boxed_local()
    }

    fn main_datacenter(&self) -> Option<Bytes> {
        let news = self.0.household.news.get()?;
        let entries = news.0.master.locality.entries.iter();
        let mut named = entries.filter(|entry| entry.key == DATACENTER);
        named.next().and_then(|entry| entry.value.clone())
    }

    fn coordinators(&self, connection: &Bytes) -> Operation<Vec<Site>> {
        let failed = Fault::genuine(ErrorCode::OPERATION_FAILED);
        let connection = String::from_utf8_lossy(connection).into_owned();
        let cluster = connection.parse::<Cluster>().map_err(|_| failed);
        let network = self.network().clone();
        async move {
            let coordinators = cluster?.coordinators().into_iter();
            let addresses = coordinators.map(|coordinator| address_of(&network, coordinator));
            let addresses = try_join_all(addresses).await?;
            Ok(addresses.iter().map(site).collect())
        }
        .boxed_local()
    }

    fn capture(
        &self,
        worker: &Rc<WorkerInterface>,
        part: Part,
        snapshot: &Snapshot,
    ) -> Operation<()> {
        let network = self.network();
        let place = network.station().place(&worker.snapshot);
        let worker = Interface::at(network, place);
        let (command, snapshot) = (snapshot.payload.clone(), uid(snapshot.id));
        async move {
            let captured = worker.attempt(0, |reply| WorkerSnapshotRequest {
                reply,
                command,
                snapshot,
                role: Bytes::from_static(role(part)),
            });
            captured.await.map(drop)
        }
        .boxed_local()
    }
}

pub fn take(snapshots: &Snapshots, asked: Asked<DistributorSnapshotRequest>) -> Operation<()> {
    let Asked { request, caller } = asked;
    let snapshot = Snapshot {
        id: id(request.id),
        payload: request.command,
    };
    let answer = Box::new(move |taken: Result<(), Fault>| {
        caller.answer(taken.map(|()| Void {}).map_err(|fault| fault.code));
    });
    let taken = snapshots.clone().request(snapshot, answer);
    taken.map_ok(|()| ()).boxed_local()
}
