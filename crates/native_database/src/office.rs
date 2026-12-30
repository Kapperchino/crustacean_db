use std::{collections::BTreeSet, io::Write};

use bytes::Bytes;
use crustacean_backup::uid::Uid;
use crustacean_core::{
    address::{Address, Contact},
    error::ErrorCode,
};
use crustacean_encryption::json::{Json, Spelling};
use crustacean_management::{
    change::Revision,
    exclusion::{Exclusion, Verdict},
    idempotency::{Notary, Stamp},
    mode::{Clerk, ProxyLimits, Settings},
    office::{Limits, Office},
    quorum::{Connection, Council, Portrait, Recognition, Reliability, Tolerance},
    ranges::{Planner, Settings as RangeSettings},
    replication::{Layout, Surveyor},
    staff::{Staff, Worker},
    survey::Usual,
};
use crustacean_native_network::{
    cluster::{Cluster, Coordinator},
    seat::{Seat, resolve},
    station::Native,
    station::NativeNetwork,
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Hosted, Operation},
};
use crustacean_special_keys::session::Clerk as Registrar;
use crustacean_wire::{
    domain::Flag,
    interface::{
        configuration::Document,
        coordination::DescriptorMutableRequest,
        management::{RangeConfiguration, WiggleMetrics},
        proxy::ExpiredIdempotencyIds,
    },
    packet::{decode, encode},
    uid::Uid as WireId,
};
use futures::{
    FutureExt,
    future::{join_all, try_join_all},
};

use crate::{
    blueprint::{Plan, is_locality_filter},
    configuring::confirm,
    database::NativeDatabase,
    errands::unique_id,
    leader::nominee_of,
    listing::{self, Process},
    record::parsed,
    transaction::NativeTransaction,
};

const MUTABILITY: u64 = 12;
const KEY_LETTERS: usize = 32;
const LETTERS: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
const REGION_PROTOCOL: u64 = 0x0FDB_00B0_6201_0001;
const UNREADABLE: Fault = Fault::genuine(ErrorCode::SERIALIZATION_FAILED);

#[derive(Clone)]
pub struct NativeOffice {
    database: NativeDatabase,
}

pub fn letters(host: &impl Host, count: usize) -> String {
    let letter = |_| LETTERS[host.between(0..LETTERS.len() as i64) as usize] as char;
    (0..count).map(letter).collect()
}

#[derive(Clone)]
pub struct NativeConnection {
    pub network: NativeNetwork,
    pub cluster: Cluster,
}

impl Connection for NativeConnection {
    fn text(&self) -> Bytes {
        self.cluster.connection()
    }

    fn name(&self) -> Bytes {
        self.cluster.name().to_owned().into()
    }

    fn size(&self) -> usize {
        self.cluster.len()
    }

    fn has_same_places(&self, other: &Self) -> bool {
        self.cluster.has_same_places(&other.cluster)
    }

    fn sorted(self) -> Self {
        Self {
            cluster: self.cluster.sorted(),
            ..self
        }
    }

    fn resolve(&self) -> Operation<Vec<Address>> {
        let (network, cluster) = (self.network.clone(), self.cluster.clone());
        async move {
            let names = cluster.names().iter().map(|name| resolve(&network, name));
            let found = join_all(names).await.into_iter().filter_map(Result::ok);
            let places: BTreeSet<Address> =
                cluster.addresses().iter().copied().chain(found).collect();
            Ok(places.into_iter().collect())
        }
        .boxed_local()
    }
}

impl NativeOffice {
    pub fn new(database: &NativeDatabase) -> Self {
        Self {
            database: database.clone(),
        }
    }

    pub fn database(&self) -> &NativeDatabase {
        &self.database
    }

    fn connection_to(&self, cluster: Cluster) -> NativeConnection {
        NativeConnection {
            network: self.database.network().clone(),
            cluster,
        }
    }

    fn fresh_key(&self, name: &[u8]) -> String {
        let name = String::from_utf8_lossy(name);
        format!("{name}:{}", letters(self.host(), KEY_LETTERS))
    }
}

impl Hosted for NativeOffice {
    type Host = Native;

    fn host(&self) -> &Native {
        self.database.host()
    }
}

impl Office for NativeOffice {
    type Transaction = NativeTransaction;

    fn limits(&self) -> Limits {
        Limits {
            rows: self.database.tuning().most_rows as usize,
            versions_per_second: self.database.tuning().versions_per_second as f64,
        }
    }

    fn unique_id(&self) -> Uid {
        unique_id(self.host())
    }

    fn follow(&self, _: &NativeTransaction, _: Uid) {}

    fn announce(&self, message: &str) {
        print!("{message}");
        std::io::stdout().flush().unwrap_or_default();
    }

    fn forget_feed(&self, id: &[u8]) {
        self.database.feeds().forget(id);
    }

    fn contact(&self, listing: &[u8]) -> Result<Contact, Fault> {
        listing::server(listing).map(|server| listing::server_contact(&server))
    }

    fn logs(&self, listing: &[u8]) -> Result<Vec<Address>, Fault> {
        listing::logs(listing)
    }
}

impl Staff for NativeOffice {
    type Worker = Process;

    fn worker(&self, listing: &[u8]) -> Result<Process, Fault> {
        Process::try_from(listing)
    }
}

impl Council for NativeOffice {
    type Connection = NativeConnection;

    fn tolerance(&self) -> Tolerance {
        Tolerance {
            retries: 3,
            pause: 2.0,
            acceptable: 1.5,
        }
    }

    fn connection(&self, text: &[u8]) -> Result<NativeConnection, Fault> {
        parsed(text).map(|cluster| self.connection_to(cluster))
    }

    fn at(&self, places: &[Address], name: &[u8]) -> NativeConnection {
        let places = places.iter().copied().map(Coordinator::Address);
        self.connection_to(Cluster::found(self.fresh_key(name), places.collect()))
    }

    fn renamed(&self, connection: &NativeConnection, name: &[u8]) -> NativeConnection {
        let cluster = connection.cluster.clone();
        self.connection_to(cluster.keyed(self.fresh_key(name)))
    }

    fn recorded_name(&self, _: &NativeTransaction) -> Option<Bytes> {
        let cluster = self.database.record().cluster();
        Some(cluster.name().to_owned().into())
    }

    fn portrait(&self, worker: &Process) -> Portrait {
        Portrait {
            class: worker.class().name().into(),
            locality: worker.locality().into(),
        }
    }

    fn reliability(&self, _: &Address) -> Reliability {
        Reliability::Reliable
    }

    fn poll(&self, connection: &NativeConnection) -> Operation<Vec<Recognition>> {
        let network = self.database.network().clone();
        let key: Bytes = connection.cluster.key.clone().into();
        let places = connection.cluster.coordinators();
        async move {
            let ask = |place| nominee_of(&network, place, key.clone(), WireId::default());
            let leaders = try_join_all(places.iter().map(ask)).await?;
            let recognition = |leader: Option<_>| match leader {
                Some(_) => Recognition::Known,
                None => Recognition::Unknown,
            };
            Ok(leaders.into_iter().map(recognition).collect())
        }
        .boxed_local()
    }

    fn is_mutable(&self, connection: &NativeConnection) -> Operation<bool> {
        let network = self.database.network().clone();
        let first = connection.cluster.coordinators().into_iter().next();
        async move {
            let coordinator = first.ok_or(Fault::INTERNAL)?;
            let remote = Seat::at(&network, &coordinator, MUTABILITY);
            let request = |reply| DescriptorMutableRequest { reply };
            let reply = remote.insist(request).await?;
            Ok(reply.mutable == Flag::On)
        }
        .boxed_local()
    }

    fn demand_untried(&self, _: &[u8]) -> Result<(), Fault> {
        Ok(())
    }

    fn remember(&self, _: &NativeConnection) {}

    fn forget(&self) {}

    fn protect(&self, _: &[Address]) -> Result<(), Fault> {
        Ok(())
    }

    fn protect_reliable(&self, _: &[Address]) -> Option<usize> {
        None
    }

    fn confirm_configuration(&self, _: &NativeTransaction) -> Operation<()> {
        confirm(self.database.clone()).boxed_local()
    }
}

impl Registrar for NativeOffice {
    fn without_configuration(&self) -> Self {
        self.clone()
    }

    fn nowhere(&self) -> NativeConnection {
        self.connection_to(Cluster::found(String::new(), Vec::new()))
    }

    fn residence(&self, listing: &[u8], attribute: &[u8]) -> Result<Option<Bytes>, Fault> {
        let server = listing::server(listing)?;
        Ok(listing::server_attribute(&server, attribute))
    }

    fn enlist(
        &self,
        connection: NativeConnection,
        place: &[u8],
    ) -> Result<Option<NativeConnection>, Fault> {
        let place = String::from_utf8_lossy(place);
        let coordinator = place.parse();
        coordinator
            .map(|coordinator| {
                let cluster = connection.cluster.with(coordinator);
                Some(NativeConnection {
                    cluster,
                    ..connection
                })
            })
            .map_err(|_| Fault::genuine(ErrorCode::CONNECTION_STRING_INVALID))
    }

    fn members(&self, connection: &NativeConnection) -> Vec<String> {
        let places = connection.cluster.coordinators();
        places.iter().map(Coordinator::to_string).collect()
    }
}

impl Clerk for NativeOffice {
    fn lock(&self) -> Bytes {
        self.unique_id().to_string().into()
    }

    fn proxy_limits(&self) -> ProxyLimits {
        let usual = self.database.tuning().usual_roles;
        ProxyLimits {
            usual_grv: usual.read_version_proxies,
            usual_commit: usual.commit_proxies,
            most_grv: usual.most_read_version_proxies,
            commit_per_grv: usual.commit_proxies_for_each_other,
        }
    }

    fn exclusion(&self, address: &[u8]) -> Option<Bytes> {
        let exclusion = Exclusion::parse(self, address);
        exclusion
            .is_valid()
            .then(|| exclusion.key(Verdict::Excluded))
    }

    fn regions(&self, description: &[u8]) -> Result<Bytes, Fault> {
        let regions = Json::read(description, Spelling::Bytes).unwrap_or(Json::Null);
        let document = Json::object([("regions", regions)]).to_bytes();
        let length = (document.len() as u32).to_le_bytes();
        let parts: [&[u8]; 3] = [&REGION_PROTOCOL.to_le_bytes(), &length, &document];
        Ok(parts.concat().into())
    }

    fn filters_localities(&self, filter: &[u8]) -> bool {
        is_locality_filter(filter)
    }

    fn announce(&self, message: &[u8]) {
        Office::announce(self, &String::from_utf8_lossy(message));
    }

    fn report(&self, event: Event) {
        Host::report(self.host(), event);
    }
}

impl Notary for NativeOffice {
    fn expired(&self, stored: &[u8]) -> Result<Stamp, Fault> {
        let ids: ExpiredIdempotencyIds =
            decode(Bytes::copy_from_slice(stored)).map_err(|_| UNREADABLE)?;
        Ok(Stamp {
            version: ids.expired,
            time: ids.expired_time,
        })
    }

    fn record(&self, expired: Stamp) -> Result<Bytes, Fault> {
        let Stamp { version, time } = expired;
        Ok(encode(&ExpiredIdempotencyIds {
            expired: version,
            expired_time: time,
        })
        .finish())
    }
}

impl Planner for NativeOffice {
    fn settings(&self, stored: &[u8]) -> Result<RangeSettings, Fault> {
        let settings = RangeConfiguration::read(&Bytes::copy_from_slice(stored));
        let RangeConfiguration { replication, team } = settings.map_err(|_| UNREADABLE)?;
        Ok(RangeSettings { replication, team })
    }

    fn settings_record(&self, settings: RangeSettings) -> Result<Bytes, Fault> {
        let RangeSettings { replication, team } = settings;
        Ok(RangeConfiguration { replication, team }.document())
    }
}

impl Surveyor for NativeOffice {
    fn layout(&self, configuration: &[(Bytes, Bytes)]) -> Result<Layout, Fault> {
        Plan::stored(self, &self.database.tuning().usual_roles, configuration)
            .map(|plan| plan.layout())
    }

    fn revision(
        &self,
        configuration: &[(Bytes, Bytes)],
        changes: &Settings,
    ) -> Result<Option<Revision>, Fault> {
        let old = Plan::stored(self, &self.database.tuning().usual_roles, configuration)?;
        let new = changes.iter().try_fold(old.clone(), |plan, (key, value)| {
            plan.with(self, key, value)
        })?;
        Ok(old.may_become(self, &new, changes).then(|| Revision {
            old: old.blueprint(),
            new: new.blueprint(),
        }))
    }

    fn usual(&self) -> Usual {
        let usual = self.database.tuning().usual_roles;
        Usual {
            resolvers: usual.resolvers,
            commit_proxies: usual.commit_proxies,
            grv_proxies: usual.read_version_proxies,
            logs: usual.logs,
        }
    }

    fn attribute(&self, listing: &[u8], name: &[u8]) -> Result<Option<Bytes>, Fault> {
        self.residence(listing, name)
    }

    fn restarted_wiggle(&self, stored: &[u8]) -> Result<Bytes, Fault> {
        let metrics = WiggleMetrics::read(&Bytes::copy_from_slice(stored));
        let metrics = metrics.map_err(|_| UNREADABLE)?;
        Ok(WiggleMetrics {
            last_round_start: 0.0,
            last_round_finish: 0.0,
            finished_round: 0,
            last_wiggle_start: 0.0,
            last_wiggle_finish: 0.0,
            finished_wiggle: 0,
            ..metrics
        }
        .document())
    }
}
