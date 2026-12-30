use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashMap},
    rc::{Rc, Weak},
};

use bytes::Bytes;
use crustacean_balancing::team::{Distance, Freshness};
use crustacean_core::address::Address;
use crustacean_native_client::{
    chart::{Chart, Direction, Located, Order, Side},
    patience::{Absences, Health, Verdict},
};
use crustacean_native_network::{service::Interface, station::NativeNetwork};
use crustacean_runtime::host::Host;
use crustacean_wire::{interface::storage::StorageServerInterface, uid::Uid};

use crate::{
    circle::{Circle, Member, datacenter, zone},
    knobs::EVICTIONS_PER_LOCATION,
    tuning::{Regard, Tuning},
};

pub mod channel {
    pub const VALUE: u32 = 0;
    pub const KEY: u32 = 1;
    pub const RANGE: u32 = 2;
    pub const SHARD_STATE: u32 = 3;
    pub const METRICS: u32 = 4;
    pub const SPLIT_METRICS: u32 = 5;
    pub const STORAGE_METRICS: u32 = 6;
    pub const WATCH: u32 = 10;
    pub const HOT_RANGES: u32 = 11;
    pub const SPLIT_RANGE: u32 = 12;
    pub const MAPPED_RANGE: u32 = 14;
    pub const FEED_STREAM: u32 = 15;
    pub const FEED_POP: u32 = 17;
    pub const FEED_VERSION: u32 = 18;
}

#[derive(Clone)]
pub struct Keepers(pub Rc<Circle>);

impl PartialEq for Keepers {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.0, &other.0)
    }
}

pub struct Atlas {
    network: NativeNetwork,
    datacenter: RefCell<Option<Bytes>>,
    zone: RefCell<Option<Bytes>>,
    tuning: Tuning,
    most: Cell<usize>,
    chart: RefCell<Chart<Keepers>>,
    servers: RefCell<HashMap<Uid, Weak<Interface>>>,
    absences: RefCell<Absences>,
}

impl Atlas {
    pub fn new(network: &NativeNetwork, datacenter: Option<Bytes>, tuning: Tuning) -> Self {
        Self {
            network: network.clone(),
            datacenter: RefCell::new(datacenter),
            zone: RefCell::default(),
            most: Cell::new(tuning.most_locations),
            tuning,
            chart: RefCell::default(),
            servers: RefCell::default(),
            absences: RefCell::default(),
        }
    }

    pub fn limit(&self, most: usize) {
        self.most.set(most);
    }

    pub fn datacenter(&self) -> Option<Bytes> {
        self.datacenter.borrow().clone()
    }

    pub fn relocate(&self, datacenter: Option<Bytes>) {
        self.datacenter.replace(datacenter);
        self.chart.take();
    }

    pub fn move_to_zone(&self, zone: Option<Bytes>) {
        self.zone.replace(zone);
        self.chart.take();
    }

    pub fn find(&self, key: &Bytes, side: Side) -> Option<Located<Keepers>> {
        let stretch = self.chart.borrow().at(key, side);
        stretch.place.map(|place| Located {
            begin: stretch.begin,
            end: stretch.end,
            place,
        })
    }

    pub fn between(
        &self,
        begin: &Bytes,
        end: &Bytes,
        direction: Direction,
        limit: i32,
    ) -> Option<Vec<Located<Keepers>>> {
        let order = Order { direction, limit };
        self.chart.borrow().between(begin, end, order)
    }

    fn interface(&self, server: &StorageServerInterface) -> Rc<Interface> {
        let place = self.network.station().place(&server.get_value);
        let mut servers = self.servers.borrow_mut();
        let known = servers.get(&server.id).and_then(Weak::upgrade);
        known
            .filter(|known| known.place() == place)
            .unwrap_or_else(|| {
                let interface = Rc::new(Interface::at(&self.network, place));
                servers.retain(|_, held| held.strong_count() > 0);
                servers.insert(server.id, Rc::downgrade(&interface));
                interface
            })
    }

    pub fn known_servers(&self) -> BTreeMap<Uid, Address> {
        let servers = self.servers.borrow();
        let known = servers.iter().filter_map(|(id, held)| {
            let server = held.upgrade()?;
            Some((*id, server.place().contact.primary))
        });
        known.collect()
    }

    fn distance(&self, server: &StorageServerInterface) -> Distance {
        let is_own = |regard: Regard, own: &RefCell<Option<Bytes>>, other: Option<Bytes>| {
            let own = own.borrow();
            regard == Regard::Heeded && own.is_some() && *own == other
        };
        let locality = &server.locality;
        let shares_zone = is_own(self.tuning.zones, &self.zone, zone(locality));
        let shares_datacenter = is_own(
            self.tuning.datacenters,
            &self.datacenter,
            datacenter(locality),
        );
        match (shares_zone, shares_datacenter) {
            (true, _) => Distance::SameMachine,
            (false, true) => Distance::SameDatacenter,
            (false, false) => Distance::Distant,
        }
    }

    fn make_room(&self) {
        let host = self.network.station();
        let mut chart = self.chart.borrow_mut();
        (0..EVICTIONS_PER_LOCATION).for_each(|_| {
            if chart.len() > self.most.get() {
                let evicted = host.between(0..chart.len() as i64);
                chart.evict(evicted as usize);
            }
        });
    }

    pub fn learn(&self, begin: &Bytes, end: &Bytes, servers: &[StorageServerInterface]) -> Keepers {
        let members = servers.iter().map(|server| Member {
            interface: self.interface(server),
            distance: self.distance(server),
        });
        let host = self.network.station();
        let circle = Circle::of(
            host,
            members.collect(),
            Freshness::MayBeStale,
            self.tuning.balancing,
        );
        let keepers = Keepers(Rc::new(circle));
        self.make_room();
        let mut chart = self.chart.borrow_mut();
        chart.insert(begin, end, Some(keepers.clone()));
        keepers
    }

    pub fn forget(&self, key: &Bytes, side: Side) {
        self.chart.borrow_mut().forget(key, side);
    }

    pub fn forget_between(&self, begin: &Bytes, end: &Bytes) {
        self.chart.borrow_mut().forget_between(begin, end);
    }

    pub fn wants_refresh(&self, keepers: &Keepers, channel: u32) -> bool {
        let failures = self.network.failures();
        let now = self.network.station().now();
        let mut absences = self.absences.borrow_mut();
        let members = keepers.0.members().iter();
        members
            .filter(|member| {
                let endpoint = member.interface.channel(channel).endpoint();
                let health = match failures.breach(endpoint) {
                    Some(_) => Health::OnlyEndpointFailed,
                    None => Health::Reachable,
                };
                let name = Bytes::copy_from_slice(&endpoint.token.to_bytes());
                absences.judge(name, health, now, &self.tuning.refreshing) == Verdict::Refresh
            })
            .count()
            > 0
    }
}
