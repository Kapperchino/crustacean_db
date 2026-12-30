use std::{net::IpAddr, rc::Rc};

use crustacean_core::{
    address::{Address as Home, Contact, Ip},
    tag::Tag,
    version::Version,
};
use crustacean_management::{exclusion::Exclusion, staff::Class};
use crustacean_native_database::listing::{Attribute, described};
use crustacean_native_network::service::{Place, Remote};
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_shard_teams::{
    enlisting::{
        Aftermath, Agency, Board, Call, Candidate, Hired, Muster, Office, Order, Patience,
        Preference, Role, Store as Shelf, Survey, Tenant as Occupant, Worker, enlist,
    },
    fitness::Ban,
    locality::{DATA_CENTER, DATA_HALL, Locality},
    pairing::{Pairing, Partner, Zone},
    recruiting::{Address, Occupation, Resident as Occupied, Twins},
    roster::ServerId,
    tracker::Answer,
    vitals::Health,
    wiggle::Migration,
};
use crustacean_wire::{
    address::Host as Machine,
    domain::Flag,
    interface::{
        proxy::Exclusion as Excluded,
        recruitment::{
            InitializeStorageReply, InitializeStorageRequest, RecruitStorageReply,
            RecruitStorageRequest, TestedServer,
        },
        settings::{EncryptionMode, StoreKind, StoreType},
        worker::ControllerInterface,
    },
    uid::Uid,
};
use futures::{FutureExt, future::pending};

use super::{
    collection::{Collection, Hiring},
    resident::{engine_name, server_id},
    stock::Tenant,
    store::Store,
};
use crate::{insistence::insist, voice::Voice};

const MOST_LODGERS: usize = 2;
const TOPIC: &str = "StorageServerRecruitment_";

pub fn place_of(exclusion: Exclusion) -> Address {
    let (family, high, low) = match exclusion.ip {
        Ip::Four(address) => (0, 0, u64::from(address)),
        Ip::Six(address) => {
            let address = u128::from_be_bytes(address);
            (1, (address >> 64) as u64, address as u64)
        }
    };
    Address {
        family,
        high,
        low,
        port: i64::from(exclusion.port),
    }
}

pub fn exclusion_of(address: &Address) -> Exclusion {
    let ip = match address.family {
        0 => Ip::Four(address.low as u32),
        _ => {
            let halves = u128::from(address.high) << 64 | u128::from(address.low);
            Ip::Six(halves.to_be_bytes())
        }
    };
    Exclusion {
        ip,
        port: address.port as u16,
    }
}

fn stable(contact: Contact) -> Home {
    contact
        .secondary
        .filter(|_| !contact.primary.is_encrypted())
        .unwrap_or(contact.primary)
}

#[derive(Clone)]
pub struct Applicant {
    offer: Rc<RecruitStorageReply>,
    place: Place,
    storage: Place,
}

impl Applicant {
    fn new(collection: &Collection, offer: RecruitStorageReply) -> Self {
        let station = collection.household.network.station();
        Self {
            place: station.place(&offer.worker.log),
            storage: station.place(&offer.worker.storage),
            offer: Rc::new(offer),
        }
    }

    fn home(&self) -> Exclusion {
        Exclusion::of(&stable(self.place.contact))
    }

    fn locality(&self) -> Locality {
        let entries = self.offer.worker.locality.entries.iter();
        entries
            .map(|entry| (entry.key.clone(), entry.value.clone()))
            .collect()
    }

    fn attributes(&self) -> Vec<Attribute> {
        let entries = self.offer.worker.locality.entries.iter();
        entries
            .map(|entry| Attribute {
                name: entry.key.clone(),
                value: entry.value.clone(),
            })
            .collect()
    }
}

impl Candidate for Applicant {
    fn worker(&self) -> Worker {
        let locality = self.locality();
        Worker {
            id: self.place.token.abbreviated(),
            home: place_of(self.home()),
            address: self.place.contact.primary.to_string(),
            locality: described(&self.attributes()),
            zone: Zone {
                datacenter: locality.get(DATA_CENTER).cloned(),
                hall: locality.get(DATA_HALL).cloned(),
            },
        }
    }
}

pub struct Outcome(Result<InitializeStorageReply, Fault>);

impl Hired for Outcome {
    fn outcome(&self) -> Result<Partner, Fault> {
        let hired = self.0.as_ref();
        hired.map_err(|fault| *fault).map(|reply| Partner {
            server: server_id(reply.interface.id),
            version: reply.added_version.0,
        })
    }
}

pub struct Bureau {
    collection: Rc<Collection>,
    applicant: Applicant,
}

impl Bureau {
    fn engine(&self, shelf: Shelf) -> StoreKind {
        let charter = &self.collection.charter;
        match shelf {
            Shelf::Usual => charter.engine,
            Shelf::Twin => charter.twin_engine,
            Shelf::Perpetual => charter.wiggle_engine.unwrap_or(StoreKind::Absent),
        }
    }
}

impl Office for Bureau {
    type Host = Voice;
    type Candidate = Applicant;
    type Hired = Outcome;

    fn host(&self) -> &Voice {
        &self.collection.voice
    }

    fn primary(&self) -> Answer {
        self.collection.primary()
    }

    fn patience(&self) -> Patience {
        Patience {
            retry: self.collection.settings.hiring.retry,
            twin: self.collection.settings.hiring.twin_patience,
        }
    }

    fn candidate(&self) -> &Applicant {
        &self.applicant
    }

    fn openings(&self) -> i32 {
        self.collection.openings.get()
    }

    fn set_openings(&self, openings: i32) {
        self.collection.openings.set(openings);
    }

    fn admits(&self) -> Answer {
        let home = self.applicant.home();
        let lodgers = {
            let everyone = self.collection.everyone();
            let homes = everyone.iter();
            let homes = homes.map(|resident| Exclusion::of(&resident.stable_address()));
            homes.filter(|other| *other == home).count()
        };
        let is_free = !self.collection.lodgings.borrow().contains(&home);
        Answer::from(lodgers <= MOST_LODGERS && is_free)
    }

    fn unique_id(&self) -> ServerId {
        server_id(Uid::random())
    }

    fn reserve(&self, interface: ServerId) {
        self.collection.recruits.borrow_mut().insert(interface);
        let home = self.applicant.home();
        self.collection.lodgings.borrow_mut().insert(home);
    }

    fn release(&self, interface: ServerId) {
        self.collection.recruits.borrow_mut().remove(&interface);
        let home = self.applicant.home();
        self.collection.lodgings.borrow_mut().remove(&home);
    }

    fn preference(&self) -> Preference {
        let charter = &self.collection.charter;
        let is_perpetual =
            charter.migration == Migration::Gradual && charter.wiggle_engine.is_some();
        Preference {
            migration: charter.migration,
            has_perpetual: Answer::from(is_perpetual),
            suits: Answer::from(is_perpetual && charter.wiggles(&self.applicant.locality())),
        }
    }

    fn store_name(&self, shelf: Shelf) -> String {
        engine_name(self.engine(shelf)).to_owned()
    }

    fn hire(&self, order: Order) -> Operation<Outcome> {
        let network = &self.collection.household.network;
        let remote: Remote<InitializeStorageRequest> = Remote::at(network, self.applicant.storage);
        let store_type = StoreType {
            kind: self.engine(order.store),
        };
        let encryption = EncryptionMode {
            kind: self.collection.charter.encryption,
        };
        let id = |ServerId { high, low }| Uid {
            first: high,
            second: low,
        };
        async move {
            let hired = remote.attempt(|reply| InitializeStorageRequest {
                seed_tag: Tag::INVALID,
                id: id(order.request),
                interface: id(order.interface),
                store_type,
                reply,
                tested_server: order.partner.map(|partner| TestedServer {
                    server: id(partner.server),
                    version: Version(partner.version),
                }),
                initial_cluster_version: Version(0),
                encryption,
            });
            Ok(Outcome(hired.await))
        }
        .boxed_local()
    }

    fn knows(&self, server: ServerId) -> Answer {
        Answer::from(self.collection.find(server).is_some())
    }

    fn add(&self, hired: &Outcome) {
        let hired = hired.0.as_ref().ok().into_iter();
        hired.for_each(|reply| {
            let class = &self.applicant.offer.class;
            let tenant = Tenant {
                store: Store::hired(&self.collection.household.network, &reply.interface),
                class: Class {
                    kind: class.class,
                    source: class.source,
                },
            };
            self.collection.admit(tenant, reply.added_version);
        });
    }

    fn stop_waiting(&self) {
        self.collection.hiring.set(Hiring::Settled);
    }

    fn recruit_again(&self) {
        self.collection.recruiting.fire();
    }
}

pub struct Bulletin(pub Rc<Collection>);

impl Board for Bulletin {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.0.voice
    }

    fn primary(&self) -> Answer {
        self.0.primary()
    }

    fn topic(&self) -> String {
        let Uid { first, second } = self.0.voice.id;
        format!("{TOPIC}{first:016x}{second:016x}")
    }

    fn idle_delay(&self) -> f64 {
        self.0.settings.hiring.idle
    }

    fn openings(&self) -> i32 {
        self.0.openings.get()
    }

    fn openings_changed(&self) -> Operation<()> {
        self.0.openings.next_change().boxed_local()
    }

    fn role(&self) -> Role {
        self.0.sought.get()
    }
}

pub struct Exchange(pub Rc<Collection>);

impl Exchange {
    fn controller(&self) -> Option<ControllerInterface> {
        let news = self.0.household.news.get();
        news.map(|news| news.0.controller.clone())
    }

    fn occupied(&self, health: Option<Health>) -> Occupation {
        let blocks = health
            .is_none_or(|health| [health.failed, health.misconfigured] == [Answer::No, Answer::No]);
        match blocks {
            true => Occupation::Blocking,
            false => Occupation::Ignored,
        }
    }
}

impl Agency for Exchange {
    type Host = Voice;
    type Candidate = Applicant;

    fn host(&self) -> &Voice {
        &self.0.voice
    }

    fn primary(&self) -> Answer {
        self.0.primary()
    }

    fn check_interval(&self) -> f64 {
        self.0.settings.hiring.twin_check
    }

    fn spin_delay(&self) -> f64 {
        self.0.settings.hiring.spin
    }

    fn survey(&self) -> Survey {
        let everyone = self.0.everyone();
        let tenants = everyone.iter().map(|resident| {
            let occupation = self.occupied(resident.health.get());
            Occupant {
                resident: Occupied {
                    address: place_of(Exclusion::of(&resident.stable_address())),
                    occupation,
                },
                address: match occupation {
                    Occupation::Blocking => resident.address().to_string(),
                    Occupation::Ignored => String::new(),
                },
            }
        });
        let bans = self.0.bans.borrow();
        let banned = bans.iter().filter(|(_, ban)| ban.get() != Ban::None);
        Survey {
            tenants: tenants.collect(),
            recruiting: self
                .0
                .lodgings
                .borrow()
                .iter()
                .copied()
                .map(place_of)
                .collect(),
            excluded: banned.map(|(address, _)| place_of(*address)).collect(),
            invalid: self
                .0
                .misplaced
                .borrow()
                .iter()
                .copied()
                .map(place_of)
                .collect(),
        }
    }

    fn name(&self, address: Address) -> String {
        exclusion_of(&address).to_string()
    }

    fn muster(&self) -> Muster {
        Muster {
            twin_target: self.0.charter.twins_in(self.0.side),
            healthy_teams: self.0.healthy_teams.get() as i32,
            datacenters: self.0.included.len(),
        }
    }

    fn twins(&self, missing: i32) -> Twins {
        Twins {
            missing: i64::from(missing),
            existing: self.0.twins.borrow().len(),
            recruiting: Answer::from(self.0.sought.get() == Role::Twin),
            none_healthy: self.0.none_healthy.get(),
        }
    }

    fn set_role(&self, role: Role) {
        self.0.sought.set(role);
    }

    fn ready(&self) -> Operation<()> {
        self.0.settling.clone().into_future().boxed_local()
    }

    fn call(&self, call: &Call) -> Operation<Rc<Applicant>> {
        let excluded = call.excluded.iter().map(|address| {
            let Exclusion { ip, port } = exclusion_of(address);
            Excluded {
                ip: Machine {
                    ip: match ip {
                        Ip::Four(address) => IpAddr::from(address.to_be_bytes()),
                        Ip::Six(address) => IpAddr::from(address),
                    },
                },
                port: i32::from(port),
            }
        });
        let excluded: Vec<Excluded> = excluded.collect();
        let critical = Flag::from(call.critical == Answer::Yes);
        let (collection, controller) = (self.0.clone(), self.controller());
        async move {
            let controller = match controller {
                Some(controller) => controller,
                None => pending().await,
            };
            let network = &collection.household.network;
            let place = network.station().place(&controller.recruit_storage);
            let offer = insist(network.clone(), place, |reply| RecruitStorageRequest {
                excluded_machines: Vec::new(),
                excluded_addresses: excluded.clone(),
                included_datacenters: collection.included.clone(),
                critical,
                reply,
            });
            let offer = offer.await?;
            Ok(Rc::new(Applicant::new(&collection, offer)))
        }
        .boxed_local()
    }

    fn controller_changed(&self) -> Operation<()> {
        let endpoint = |controller: Option<ControllerInterface>| {
            controller.map(|controller| controller.recruit_storage.endpoint)
        };
        let household = self.0.household.clone();
        let known = endpoint(self.controller());
        async move {
            let mut current = known.clone();
            while current == known {
                household.news.next_change().await?;
                let news = household.news.get();
                current = endpoint(news.map(|news| news.0.controller.clone()));
            }
            Ok(())
        }
        .boxed_local()
    }

    fn health_changed(&self) -> Operation<()> {
        self.0.none_healthy.next_change().boxed_local()
    }

    fn restarted(&self) -> Operation<()> {
        self.0.recruiting.next().boxed_local()
    }

    fn enlist(&self, candidate: &Applicant, role: Role, pairing: Rc<Pairing>) {
        let bureau = Bureau {
            collection: self.0.clone(),
            applicant: candidate.clone(),
        };
        self.0.crew.add(enlist(bureau, role, pairing));
    }

    fn doomed_twin(&self, place: usize) -> Option<ServerId> {
        let twins = self.0.twins.borrow();
        let mut twins = twins.values().skip(place).take(1);
        let doomed = twins.find(|twin| self.0.houses(&twin.tenant()) && !twin.killed.is_settled());
        doomed.map(|twin| twin.id)
    }

    fn kill_twin(&self, place: usize) -> Aftermath {
        let twin = self.0.twins.borrow().values().nth(place).cloned();
        twin.iter().for_each(|twin| twin.killed.settle(Ok(())));
        match self.0.is_dissolved() {
            true => Aftermath::Destroyed,
            false => Aftermath::Continuing,
        }
    }
}
