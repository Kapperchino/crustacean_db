use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_cluster_controller::{
    muster::{
        Acquaintance, Charter, Crew, DataCenter, Domicile, LogPlan, Past, Plan, Reach, Region, Yard,
    },
    office::Reply,
    placement::Storage,
};
use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_native_network::{service::Remote, station::NativeNetwork};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Operation,
};
use crustacean_transport::station::Station;
use crustacean_wire::{
    address::RequestStream,
    domain::Flag,
    interface::{
        master::UpdateRecoveryDataRequest,
        proxy::{CommitProxyInterface, GrvProxyInterface},
        recruitment::{
            InitializeCommitProxyRequest, InitializeGrvProxyRequest, InitializeResolverRequest,
            InitializeStorageRequest,
        },
        resolver::ResolverInterface,
    },
    reply::{ReplyPromise, Request},
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

use super::{
    cradle::{NativeCradle, RECRUITING, failing_with},
    dominion::{Creation, Dominion, Status},
    lineage::Lineage,
    placing::place,
    regency::past,
    translation::{obstacle, store_type},
};
use crate::{
    insistence::{insist, insist_unless_failed, unless_gone},
    voice::Voice,
};

const ONE_REGION: &str = "a controller without C++ leads databases of one region";

type Seats<T> = Rc<RefCell<Vec<Option<T>>>>;

pub struct NativeYard {
    pub dominion: Rc<Dominion>,
    pub old: Rc<Lineage>,
    commit_proxies: Seats<CommitProxyInterface>,
    grv_proxies: Seats<GrvProxyInterface>,
    resolvers: Seats<ResolverInterface>,
}

fn employ<Q: Request>(
    network: &NativeNetwork,
    stream: &RequestStream,
    failure: ErrorCode,
    seats: &Seats<Q::Reply>,
    member: usize,
    request: impl Fn(ReplyPromise<Q::Reply>) -> Q + 'static,
) -> Operation<()>
where
    Q::Reply: Clone + 'static,
{
    let place = network.station().place(stream);
    let (network, seats) = (network.clone(), seats.clone());
    async move {
        let answer = insist_unless_failed(network, place, RECRUITING, request);
        let hired = failing_with(answer, failure).await?;
        let mut seats = seats.borrow_mut();
        let count = seats.len().max(member + 1);
        seats.resize_with(count, || None);
        seats[member] = Some(hired);
        Ok(())
    }
    .boxed_local()
}

fn complete<T: Clone>(seats: &Seats<T>) -> Vec<T> {
    seats.borrow().iter().flatten().cloned().collect()
}

fn recruit_from<T>(workers: &[T], member: usize) -> Result<&T, Fault> {
    let worker = workers.get(member);
    worker.ok_or_else(|| Fault::violated("a crew is recruited member by member"))
}

impl NativeYard {
    pub fn new(dominion: &Rc<Dominion>, old: &Rc<Lineage>) -> Self {
        Self {
            dominion: dominion.clone(),
            old: old.clone(),
            commit_proxies: Rc::default(),
            grv_proxies: Rc::default(),
            resolvers: Rc::default(),
        }
    }

    fn replied(&self, kind: &'static std::ffi::CStr, stream: &RequestStream) {
        let id = stream.endpoint.token.abbreviated();
        self.dominion
            .report(Event::info(kind).detail(c"WorkerID", id));
    }

    fn commit_proxy(&self, member: usize) -> Result<Operation<()>, Fault> {
        let dominion = &self.dominion;
        let recruits = dominion.recruits()?;
        let worker = recruit_from(&recruits.commit_proxies, member)?;
        self.replied(c"CommitProxyReplies", &worker.commit_proxy);
        let request = InitializeCommitProxyRequest {
            master: dominion.master.clone(),
            master_lifetime: dominion.lifetime.clone(),
            recovery_count: dominion.recovery_count() + 1,
            recovery_transaction_version: dominion.bounds.get().first,
            first_proxy: match member {
                0 => Flag::On,
                _ => Flag::Off,
            },
            reply: ReplyPromise::to(Default::default()),
            encryption: dominion.encryption(),
            index: member as u16,
        };
        Ok(employ(
            dominion.network(),
            &worker.commit_proxy,
            ErrorCode::COMMIT_PROXY_FAILED,
            &self.commit_proxies,
            member,
            move |reply| InitializeCommitProxyRequest {
                reply,
                ..request.clone()
            },
        ))
    }

    fn grv_proxy(&self, member: usize) -> Result<Operation<()>, Fault> {
        let dominion = &self.dominion;
        let recruits = dominion.recruits()?;
        let worker = recruit_from(&recruits.grv_proxies, member)?;
        self.replied(c"GrvProxyReplies", &worker.grv_proxy);
        let request = InitializeGrvProxyRequest {
            master: dominion.master.clone(),
            master_lifetime: dominion.lifetime.clone(),
            recovery_count: dominion.recovery_count() + 1,
            reply: ReplyPromise::to(Default::default()),
        };
        Ok(employ(
            dominion.network(),
            &worker.grv_proxy,
            ErrorCode::GRV_PROXY_FAILED,
            &self.grv_proxies,
            member,
            move |reply| InitializeGrvProxyRequest {
                reply,
                ..request.clone()
            },
        ))
    }

    fn resolver(&self, member: usize) -> Result<Operation<()>, Fault> {
        let dominion = &self.dominion;
        let recruits = dominion.recruits()?;
        let worker = recruit_from(&recruits.resolvers, member)?;
        self.replied(c"ResolverReplies", &worker.resolver);
        let request = InitializeResolverRequest {
            master_lifetime: dominion.lifetime.clone(),
            recovery_count: dominion.recovery_count() + 1,
            commit_proxy_count: recruits.commit_proxies.len() as i32,
            resolver_count: recruits.resolvers.len() as i32,
            master: Default::default(),
            reply: ReplyPromise::to(Default::default()),
            encryption: dominion.encryption(),
        };
        Ok(employ(
            dominion.network(),
            &worker.resolver,
            ErrorCode::RESOLVER_FAILED,
            &self.resolvers,
            member,
            move |reply| InitializeResolverRequest {
                reply,
                ..request.clone()
            },
        ))
    }

    fn data_center(&self, region: Region) -> DataCenter {
        match region {
            Region::Primary => self.dominion.home.borrow().clone(),
            Region::Remote => None,
        }
    }
}

impl Yard for NativeYard {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.dominion.voice
    }

    fn plan(&self) -> Plan {
        let plan = self.dominion.plan.borrow();
        match (plan.is_valid(), plan.configuration().numbers.initialized) {
            (true, _) => Plan::Usable,
            (false, 0) => Plan::Absent,
            (false, _) => Plan::Malformed,
        }
    }

    fn past(&self) -> Past {
        past(&self.dominion)
    }

    fn announce(&self, charter: Charter) -> Result<(), Fault> {
        let dominion = &self.dominion;
        let status = match charter {
            Charter::NeverCreated => {
                dominion.creation.set(Creation::Now);
                dominion.announce(Status::ConfigurationNeverCreated)
            }
            Charter::Missing => dominion.announce(Status::ConfigurationMissing),
            Charter::Invalid => {
                let invalid = Event::new(Severity::Warning, c"MasterRecoveryInvalidConfiguration");
                dominion.report(invalid.detail(c"Conf", dominion.described_plan()));
                dominion.announce(Status::ConfigurationInvalid)
            }
            Charter::Granted => {
                dominion.court.settle_encryption(dominion.encryption());
                dominion
                    .announce(Status::RecruitingTransactionServers)
                    .detail(c"Conf", dominion.described_plan())
                    .detail(c"RequiredCommitProxies", 1_i64)
                    .detail(c"RequiredGrvProxies", 1_i64)
                    .detail(c"RequiredResolvers", 1_i64)
            }
        };
        dominion.report(status);
        Ok(())
    }

    fn router_tags(&self) -> Vec<i32> {
        let former = self.dominion.ledger.former.borrow();
        let older = former.former.iter().map(|old| old.logs.log_router_tags);
        [former.log_router_tags].into_iter().chain(older).collect()
    }

    fn place(&self, router_tags: i32) -> Operation<()> {
        let dominion = self.dominion.clone();
        let storage = match dominion.bounds.get().end {
            Version(0) => Storage::Missing,
            _ => Storage::Existing,
        };
        async move {
            let plan = dominion.plan.borrow().clone();
            if let Some(reason) = obstacle(&plan, dominion.court.household.company.controller) {
                let refused = Event::new(Severity::Alarm, c"ConfigurationNotLed");
                dominion.report(refused.detail(c"Reason", reason));
                pending::<()>().await;
            }
            let recruits = place(dominion.court.clone(), plan, storage, router_tags).await?;
            dominion.recruits.replace(Some(recruits));
            Ok(())
        }
        .boxed_local()
    }

    fn primary(&self) -> DataCenter {
        let recruits = self.dominion.recruits.borrow();
        recruits.as_ref()?.datacenter.clone()
    }

    fn regions(&self) -> Vec<Bytes> {
        let plan = self.dominion.plan.borrow();
        let regions = plan.configuration().regions.iter();
        regions.map(|region| region.datacenter.clone()).collect()
    }

    fn settle(&self, remote: DataCenter) -> Result<(), Fault> {
        let dominion = &self.dominion;
        let recruits = dominion.recruits()?;
        let shown = |data_center: DataCenter| super::court::printed(data_center);
        dominion.home.replace(recruits.datacenter.clone());
        let status = dominion
            .announce(Status::InitializingTransactionServers)
            .detail(c"CommitProxies", recruits.commit_proxies.len())
            .detail(c"GrvProxies", recruits.grv_proxies.len())
            .detail(c"TLogs", recruits.logs.len())
            .detail(c"Resolvers", recruits.resolvers.len())
            .detail(c"SatelliteTLogs", recruits.satellite_logs.len())
            .detail(c"OldLogRouters", recruits.old_log_routers.len())
            .detail(c"StorageServers", recruits.storage_servers.len())
            .detail(c"BackupWorkers", recruits.backup_workers.len())
            .detail(c"PrimaryDcIds", shown(recruits.datacenter))
            .detail(c"RemoteDcIds", shown(remote));
        dominion.report(status);
        dominion.seeds.take();
        Ok(())
    }

    fn epoch_end(&self) -> Version {
        self.dominion.bounds.get().end
    }

    fn storage(&self) -> Vec<DataCenter> {
        let recruits = self.dominion.recruits.borrow();
        let workers = recruits
            .iter()
            .flat_map(|recruits| &recruits.storage_servers);
        workers
            .map(|worker| super::court::attribute(&worker.locality, b"dcid"))
            .collect()
    }

    fn seed(&self, candidate: usize, tag: Tag) -> Operation<Reply> {
        let dominion = self.dominion.clone();
        async move {
            let recruits = dominion.recruits()?;
            let worker = recruit_from(&recruits.storage_servers, candidate)?;
            let engine = dominion
                .plan
                .borrow()
                .configuration()
                .numbers
                .storage_engine;
            let host = &dominion.voice.host;
            let place = host.place(&worker.storage);
            let remote: Remote<InitializeStorageRequest> = Remote::at(dominion.network(), place);
            let answer = remote.attempt(|reply| InitializeStorageRequest {
                seed_tag: tag,
                id: host.random_id(),
                interface: host.random_id(),
                store_type: store_type(engine),
                reply,
                tested_server: None,
                initial_cluster_version: dominion.bounds.get().first,
                encryption: dominion.encryption(),
            });
            match answer.await {
                Ok(seeded) => {
                    dominion.seeds.borrow_mut().push(seeded.interface);
                    Ok(Reply::Accepted)
                }
                Err(Fault {
                    code: ErrorCode::RECRUITMENT_FAILED | ErrorCode::REQUEST_MAYBE_DELIVERED,
                    ..
                }) => Ok(Reply::Declined),
                Err(fault) => Err(fault),
            }
        }
        .boxed_local()
    }

    fn populate(&self, domiciles: &[Domicile]) -> Result<(), Fault> {
        let localities = domiciles.iter().cloned();
        let localities = localities.map(|domicile| (domicile.data_center, domicile.locality));
        self.dominion.localities.replace(localities.collect());
        let recruited = Event::info(c"ClusterRecoveryRecruitedInitialStorageServers");
        let count = self.dominion.seeds.borrow().len();
        self.dominion
            .report(recruited.detail(c"TargetCount", count));
        Ok(())
    }

    fn strength(&self, crew: Crew) -> usize {
        let recruits = self.dominion.recruits.borrow();
        recruits.as_ref().map_or(0, |recruits| match crew {
            Crew::CommitProxies => recruits.commit_proxies.len(),
            Crew::GrvProxies => recruits.grv_proxies.len(),
            Crew::Resolvers => recruits.resolvers.len(),
        })
    }

    fn initialise(&self, crew: Crew, member: usize) -> Operation<()> {
        let asked = match crew {
            Crew::CommitProxies => self.commit_proxy(member),
            Crew::GrvProxies => self.grv_proxy(member),
            Crew::Resolvers => self.resolver(member),
        };
        asked.unwrap_or_else(|fault| ready(Err(fault)).boxed_local())
    }

    fn install(&self, crew: Crew) -> Result<(), Fault> {
        let mut frontends = self.dominion.frontends.borrow_mut();
        let complete = match crew {
            Crew::CommitProxies => {
                frontends.commit_proxies = complete(&self.commit_proxies);
                c"CommitProxyInitializationComplete"
            }
            Crew::GrvProxies => {
                frontends.grv_proxies = complete(&self.grv_proxies);
                c"GrvProxyInitializationComplete"
            }
            Crew::Resolvers => {
                frontends.resolvers = complete(&self.resolvers);
                c"ResolverInitializationComplete"
            }
        };
        self.dominion.report(Event::info(complete));
        Ok(())
    }

    fn reach(&self) -> Reach {
        let plan = self.dominion.plan.borrow();
        match plan.configuration().numbers.usable_regions {
            ..=1 => Reach::OneRegion,
            _ => Reach::ManyRegions,
        }
    }

    fn acquaintance(&self, region: Region) -> Acquaintance {
        let localities = self.dominion.localities.borrow();
        match localities.contains_key(&self.data_center(region)) {
            true => Acquaintance::Known,
            false => Acquaintance::Unknown,
        }
    }

    fn acquaint(&self, _region: Region) -> Result<(), Fault> {
        Err(Fault::violated(ONE_REGION))
    }

    fn log_plan(&self) -> LogPlan {
        let plan = self.dominion.plan.borrow();
        let logs = self.dominion.recruits.borrow();
        LogPlan {
            logs: logs
                .as_ref()
                .map_or(0, |recruits| recruits.logs.len() as i32),
            desired_routers: plan.configuration().numbers.log_routers,
        }
    }

    fn recruit_remote(&self, _routers: i32) -> Result<(), Fault> {
        Err(Fault::violated(ONE_REGION))
    }

    fn begin_epoch(&self) -> Operation<()> {
        self.dominion.primary_locality.set(Locality::SPECIAL);
        self.dominion.logs.replace(None);
        let (dominion, cradle) = (
            self.dominion.clone(),
            NativeCradle::new(&self.dominion, &self.old),
        );
        async move {
            let logs = cradle?.found().await?;
            dominion.logs.replace(Some(logs));
            Ok(())
        }
        .boxed_local()
    }

    fn inform(&self) -> Operation<()> {
        let dominion = self.dominion.clone();
        async move {
            let frontends = dominion.frontends.borrow().clone();
            let bounds = dominion.bounds.get();
            let network = dominion.network().clone();
            let place = network
                .station()
                .place(&dominion.master.update_recovery_data());
            let answer = insist(network, place, |reply| UpdateRecoveryDataRequest {
                recovery_transaction_version: bounds.first,
                last_epoch_end: bounds.end,
                commit_proxies: frontends.commit_proxies.clone(),
                resolvers: frontends.resolvers.clone(),
                version_epoch: bounds.epoch,
                reply,
                primary_locality: dominion.primary_locality.get(),
            });
            unless_gone(answer.await).await.map(drop)
        }
        .boxed_local()
    }
}
