use std::{cell::RefCell, collections::HashSet, rc::Rc};

use bytes::{BufMut, Bytes, BytesMut};
use crustacean_commit_proxy::{
    assembly::Place as Position,
    catalog::Location,
    distribution::MetricsQuery,
    exclusions::{ExclusionQuery, Safety},
    granules::{Extent, GranuleQuery, Granules, Purpose},
    locations::LocationQuery,
    queries::{Direction, Question, Wish},
    rejoin::{Rejoin, RejoinQuery, Residence},
    relay::{Broadcast, Relay},
    restoration::StatePart,
    snapshots::SnapQuery,
    system::{DATABASE_END, LOCALITIES},
    tenant_ids::TenantQuery,
    uid::Uid as Id,
    world::Row,
};
use crustacean_core::{key::KeyRange, protocol, version::Version};
use crustacean_native_database::message::LATEST;
use crustacean_native_network::{
    service::{Asked, Caller, Remote},
    station::NativeNetwork,
};
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_wire::{
    address::RequestStream,
    domain::Flag,
    interface::{
        blob_manager::BlobManagerExclusionSafetyRequest,
        common::{NO_TENANT, TenantInfo, Void},
        distributor::{
            DistributorExclusionSafetyRequest, DistributorMetricsReply, DistributorMetricsRequest,
        },
        granules::{BlobGranuleLocationsReply, BlobGranuleLocationsRequest, GranuleOwner},
        proxy::{
            ExclusionSafetyReply, ExclusionSafetyRequest, KeyLocationsReply, KeyLocationsRequest,
            ServerTag, Shard, ShardMetricsReply, ShardMetricsRequest, SnapshotRequest,
            TenantIdReply, TenantIdRequest, TestingPair,
        },
        resolver::TransactionStateRequest,
        storage_state::{StorageServerRejoinInfoReply, StorageServerRejoinInfoRequest, TagSince},
    },
    reply::Request,
};
use futures::FutureExt;

use crate::{
    insistence::{begun, insist, unless_gone},
    proxy_data::ProxyData,
    state_world::{Listed, proxy_id, wire_id},
};

pub struct Query<Q: Request>(pub Asked<Q>);

impl<Q: Request + 'static> Question for Query<Q> {
    fn refuse(self, fault: Fault) {
        self.0.caller.answer(Err(fault.code));
    }
}

fn since(version: Version) -> Option<Version> {
    Some(version).filter(|version| *version != LATEST)
}

fn owner(tenant: &TenantInfo) -> Option<i64> {
    Some(tenant.id).filter(|id| *id != NO_TENANT)
}

fn direction(reverse: Flag) -> Direction {
    match reverse {
        Flag::On => Direction::Downwards,
        Flag::Off => Direction::Upwards,
    }
}

impl TenantQuery for Query<TenantIdRequest> {
    fn name(&self) -> Bytes {
        self.0.request.name.clone()
    }

    fn since(&self) -> Option<Version> {
        since(self.0.request.minimum_tenant_version)
    }

    fn answer(self, id: i64) {
        self.0.caller.answer(Ok(TenantIdReply { id }));
    }
}

pub struct LocationCall {
    wish: Wish,
    caller: Caller<KeyLocationsReply>,
}

impl From<Asked<KeyLocationsRequest>> for LocationCall {
    fn from(Asked { request, caller }: Asked<KeyLocationsRequest>) -> Self {
        Self {
            wish: Wish {
                tenant: owner(&request.tenant),
                since: since(request.minimum_tenant_version),
                begin: request.begin,
                end: request.end,
                limit: request.limit,
                direction: direction(request.reverse),
            },
            caller,
        }
    }
}

fn clamped(tenant: Option<i64>, begin: &Bytes, end: &Bytes) -> Result<KeyRange, Fault> {
    let range = match tenant.map(i64::to_be_bytes) {
        None => KeyRange::new(begin.clone(), end.clone()),
        Some(prefix) => {
            let first = match begin.starts_with(&prefix) {
                true => begin.clone(),
                false => Bytes::copy_from_slice(&prefix),
            };
            let last = match end.starts_with(&prefix) {
                true => end.clone(),
                false => [&prefix, DATABASE_END].concat().into(),
            };
            KeyRange::new(first, last)
        }
    };
    range.map_err(Fault::genuine)
}

fn located(
    tenant: Option<i64>,
    locations: &[Location<Listed>],
) -> Result<KeyLocationsReply, Fault> {
    let shards = locations.iter().map(|location| {
        let hosts = location.hosts.iter();
        Ok(Shard {
            range: clamped(tenant, &location.begin, &location.end)?,
            servers: hosts
                .filter_map(|host| host.contact.interface().cloned())
                .collect(),
        })
    });
    let hosts = || locations.iter().flat_map(|location| &location.hosts);
    Ok(KeyLocationsReply {
        shards: shards.collect::<Result<_, Fault>>()?,
        testing_pairs: hosts()
            .filter_map(|host| {
                let twin = host.twin.as_ref()?;
                Some(TestingPair {
                    server: host.contact.interface()?.id,
                    pair: twin.interface()?.clone(),
                })
            })
            .collect(),
        server_tags: hosts()
            .filter_map(|host| {
                Some(ServerTag {
                    server: host.contact.interface()?.id,
                    tag: host.tag,
                })
            })
            .collect(),
    })
}

impl Question for LocationCall {
    fn refuse(self, fault: Fault) {
        self.caller.answer(Err(fault.code));
    }
}

impl LocationQuery<Listed> for LocationCall {
    fn wish(&self) -> &Wish {
        &self.wish
    }

    fn answer(self, locations: &[Location<Listed>]) {
        let reply = located(self.wish.tenant, locations);
        self.caller.answer(reply.map_err(|fault| fault.code));
    }
}

pub struct GranuleCall {
    data: Rc<ProxyData>,
    wish: Wish,
    purpose: Purpose,
    caller: Caller<BlobGranuleLocationsReply>,
}

impl GranuleCall {
    pub fn new(data: &Rc<ProxyData>, asked: Asked<BlobGranuleLocationsRequest>) -> Self {
        let Asked { request, caller } = asked;
        Self {
            data: data.clone(),
            wish: Wish {
                tenant: owner(&request.tenant),
                since: since(request.minimum_tenant_version),
                begin: request.begin,
                end: request.end,
                limit: request.limit,
                direction: direction(request.reverse),
            },
            purpose: match request.only_granules {
                Flag::On => Purpose::Outlining,
                Flag::Off => Purpose::Reading,
            },
            caller,
        }
    }
}

impl Question for GranuleCall {
    fn refuse(self, fault: Fault) {
        self.caller.answer(Err(fault.code));
    }
}

impl GranuleQuery for GranuleCall {
    fn wish(&self) -> &Wish {
        &self.wish
    }

    fn purpose(&self) -> Purpose {
        self.purpose
    }

    fn answer(self, granules: Granules) {
        let found = granules.found.into_iter().map(|granule| {
            Ok(GranuleOwner {
                range: KeyRange::new(granule.begin, granule.end)?,
                worker: wire_id(granule.worker),
            })
        });
        let known = self.data.blob_workers.borrow();
        let workers = granules.workers.iter();
        let reply = found
            .collect::<Result<_, _>>()
            .map(|found| BlobGranuleLocationsReply {
                granules: found,
                workers: workers
                    .filter_map(|worker| known.get(worker).cloned())
                    .collect(),
                more: match granules.extent {
                    Extent::Everything => Flag::Off,
                    Extent::Part => Flag::On,
                },
            });
        self.caller.answer(reply);
    }
}

pub struct RejoinCall {
    data: Rc<ProxyData>,
    asked: Asked<StorageServerRejoinInfoRequest>,
}

impl RejoinCall {
    pub fn new(data: &Rc<ProxyData>, asked: Asked<StorageServerRejoinInfoRequest>) -> Self {
        let data = data.clone();
        Self { data, asked }
    }
}

fn locality_key(datacenter: Option<&Bytes>) -> Bytes {
    let mut key = BytesMut::from(LOCALITIES.prefix());
    key.put_u8(u8::from(datacenter.is_some()));
    datacenter.into_iter().for_each(|datacenter| {
        key.put_u32_le(datacenter.len() as u32);
        key.put_slice(datacenter);
    });
    key.freeze()
}

impl Question for RejoinCall {
    fn refuse(self, fault: Fault) {
        self.asked.caller.answer(Err(fault.code));
    }
}

impl RejoinQuery for RejoinCall {
    fn server(&self) -> Id {
        proxy_id(self.asked.request.id)
    }

    fn datacenter(&self) -> Option<Bytes> {
        self.asked.request.datacenter.clone()
    }

    fn locality_key(&self) -> Bytes {
        locality_key(self.asked.request.datacenter.as_ref())
    }

    fn answer(self, rejoin: &Rejoin) {
        let (new_tag, new_locality) = match rejoin.residence {
            Residence::Upgraded(tag) => (Some(tag), Flag::Off),
            Residence::Founding(tag) => (Some(tag), Flag::On),
            Residence::Settled | Residence::Moved(_) | Residence::Unlisted => (None, Flag::Off),
        };
        let history = rejoin.history.iter().map(|former| TagSince {
            version: former.until,
            tag: former.tag,
        });
        self.asked.caller.answer(Ok(StorageServerRejoinInfoReply {
            version: self.data.stats.version.get(),
            tag: rejoin.tag,
            new_tag,
            new_locality,
            history: history.collect(),
            encryption: self.data.terms.encryption.clone(),
        }));
    }
}

pub struct MetricsCall {
    data: Rc<ProxyData>,
    asked: Asked<ShardMetricsRequest>,
}

impl MetricsCall {
    pub fn new(data: &Rc<ProxyData>, asked: Asked<ShardMetricsRequest>) -> Self {
        let data = data.clone();
        Self { data, asked }
    }
}

impl Question for MetricsCall {
    fn refuse(self, fault: Fault) {
        self.asked.caller.answer(Err(fault.code));
    }
}

impl MetricsQuery for MetricsCall {
    type Metrics = DistributorMetricsReply;

    fn ask(&self) -> Option<Operation<DistributorMetricsReply>> {
        let news = self.data.news.get()?;
        let network = self.data.network().clone();
        let door = &news.0.distributor.as_ref()?.get_metrics;
        let place = network.station().place(door);
        let request = &self.asked.request;
        let (range, limit) = (request.range.clone(), request.limit);
        let asked = insist(network, place, move |reply| DistributorMetricsRequest {
            range: range.clone(),
            limit,
            reply,
            only_middle: Flag::Off,
        });
        Some(asked.boxed_local())
    }

    fn answer(self, metrics: DistributorMetricsReply) {
        self.asked.caller.answer(Ok(ShardMetricsReply {
            shards: metrics.shards,
        }));
    }
}

impl SnapQuery for Query<SnapshotRequest> {
    fn payload(&self) -> Bytes {
        self.0.request.command.clone()
    }

    fn id(&self) -> Id {
        proxy_id(self.0.request.id)
    }

    fn done(self) {
        self.0.caller.answer(Ok(Void {}));
    }
}

pub struct ExclusionCall {
    data: Rc<ProxyData>,
    asked: Asked<ExclusionSafetyRequest>,
}

fn safety(safe: Flag) -> Safety {
    match safe {
        Flag::On => Safety::Safe,
        Flag::Off => Safety::Unsafe,
    }
}

impl ExclusionCall {
    pub fn new(data: &Rc<ProxyData>, asked: Asked<ExclusionSafetyRequest>) -> Self {
        let data = data.clone();
        Self { data, asked }
    }
}

impl Question for ExclusionCall {
    fn refuse(self, fault: Fault) {
        self.asked.caller.answer(Err(fault.code));
    }
}

impl ExclusionQuery for ExclusionCall {
    fn ask_distributor(&self) -> Option<Operation<Safety>> {
        let news = self.data.news.get()?;
        let network = self.data.network();
        let door = &news.0.distributor.as_ref()?.check_exclusion_safety;
        let remote = Remote::at(network, network.station().place(door));
        let exclusions = self.asked.request.exclusions.clone();
        let asked = async move {
            let request = |reply| DistributorExclusionSafetyRequest { exclusions, reply };
            remote
                .attempt(request)
                .await
                .map(|reply| safety(reply.safe))
        };
        Some(asked.boxed_local())
    }

    fn blob_manager(&self) -> Option<Id> {
        let news = self.data.news.get()?;
        let manager = news.0.blob_manager.as_ref();
        manager.map(|manager| proxy_id(manager.id))
    }

    fn ask_blob_manager(&self) -> Operation<Safety> {
        let news = self.data.news.get();
        let manager = news.and_then(|news| news.0.blob_manager.clone());
        let network = self.data.network().clone();
        let exclusions = self.asked.request.exclusions.clone();
        async move {
            let manager = manager.ok_or_else(|| Fault::violated("a blob manager is known"))?;
            let place = network.station().place(&manager.check_exclusion_safety);
            let remote = Remote::at(&network, place);
            let request = |reply| BlobManagerExclusionSafetyRequest { exclusions, reply };
            remote
                .attempt(request)
                .await
                .map(|reply| safety(reply.safe))
        }
        .boxed_local()
    }

    fn answer(self, safety: Safety) {
        self.asked.caller.answer(Ok(ExclusionSafetyReply {
            safe: match safety {
                Safety::Safe => Flag::On,
                Safety::Unsafe => Flag::Off,
            },
        }));
    }
}

pub struct StatePiece(pub Asked<TransactionStateRequest>);

impl StatePiece {
    pub fn rows(&self) -> impl Iterator<Item = Row> {
        let rows = self.0.request.rows.iter();
        rows.map(|protocol::Row { key, value }| Row {
            key: key.clone(),
            value: value.clone(),
        })
    }
}

impl StatePart for StatePiece {
    fn sequence(&self) -> i64 {
        self.0.request.sequence as i64
    }

    fn place(&self) -> Position {
        match self.0.request.last {
            Flag::On => Position::Last,
            Flag::Off => Position::Within,
        }
    }
}

pub struct Relayed {
    network: NativeNetwork,
    request: Rc<TransactionStateRequest>,
    caller: RefCell<Option<Caller<Void>>>,
}

impl Relayed {
    pub fn new(network: &NativeNetwork, StatePiece(asked): StatePiece) -> Self {
        Self {
            network: network.clone(),
            request: Rc::new(asked.request),
            caller: RefCell::new(Some(asked.caller)),
        }
    }
}

impl Broadcast for Relayed {
    fn listeners(&self) -> usize {
        self.request.broadcast.len()
    }

    fn send(&self, Relay { to, onwards }: Relay) -> Operation<()> {
        let listeners = &self.request.broadcast;
        let place = self.network.station().place(&RequestStream {
            endpoint: listeners[to].clone(),
        });
        let (network, request) = (self.network.clone(), self.request.clone());
        let onwards = listeners[onwards].to_vec();
        let sent = async move {
            let asked = insist(network, place, |reply| TransactionStateRequest {
                rows: request.rows.clone(),
                sequence: request.sequence,
                last: request.last,
                broadcast: onwards.clone(),
                reply,
            });
            unless_gone(asked.await).await.map(drop)
        };
        begun(sent.boxed_local())
    }

    fn acknowledge(&self) {
        let caller = self.caller.take();
        caller
            .into_iter()
            .for_each(|caller| caller.answer(Ok(Void {})));
    }
}

pub fn over_quota(tenants: Vec<i64>) -> HashSet<i64> {
    tenants.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_shard_is_clamped_to_its_tenant() {
        let text = |text: &[u8]| Bytes::copy_from_slice(text);
        let whole = clamped(None, &text(b"a"), &text(b"\xff")).unwrap();
        assert_eq!(whole.end(), &text(b"\xff"));
        let prefix = 5_i64.to_be_bytes();
        let middle = [&prefix[..], b"m"].concat();
        let first = clamped(Some(5), &text(b""), &middle.clone().into()).unwrap();
        assert_eq!(first.begin(), &text(&prefix));
        assert_eq!(first.end(), &text(&middle));
        let last = clamped(Some(5), &middle.into(), &text(b"\xff")).unwrap();
        assert_eq!(last.end(), &text(&[&prefix[..], b"\xff\xff"].concat()));
    }

    #[test]
    fn a_datacenter_names_its_locality() {
        assert_eq!(locality_key(None), b"\xff/tagLocalityList/\0"[..]);
        let known = locality_key(Some(&"dc".into()));
        assert_eq!(known, b"\xff/tagLocalityList/\x01\x02\0\0\0dc"[..]);
    }
}
