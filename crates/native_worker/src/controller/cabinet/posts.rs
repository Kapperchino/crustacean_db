use std::{ffi::CStr, rc::Rc};

use crustacean_cluster_controller::{
    blob::claim_epoch,
    class::Role,
    incumbents::Stage,
    office::{License, Milestone},
    singletons::Office,
};
use crustacean_knobs::{knob::Knob, table};
use crustacean_native_network::{
    insistence::{insist, insist_unless_failed},
    station::NativeNetwork,
};
use crustacean_runtime::{
    event::Event,
    host::{Host, Operation},
};
use crustacean_transport::failure::Endurance;
use crustacean_wire::{
    address::RequestStream,
    interface::{
        blob_manager::{
            BlobManagerInterface, BlobMigratorInterface, HaltBlobGranulesRequest,
            HaltBlobManagerRequest, HaltBlobMigratorRequest,
        },
        common::{LocalityData, Void},
        consistency_scan::{ConsistencyScanInterface, HaltConsistencyScanRequest},
        coordination::{ClientDbInfo, EncryptKeyProxyInterface},
        database_info::ServerDbInfo,
        distributor::{DataDistributorInterface, HaltDataDistributorRequest},
        encryption::HaltEncryptKeyProxyRequest,
        ratekeeper::{HaltRatekeeperRequest, RatekeeperInterface},
        recruitment::{
            InitializeBlobManagerRequest, InitializeBlobMigratorRequest,
            InitializeConsistencyScanRequest, InitializeDataDistributorRequest,
            InitializeEncryptKeyProxyRequest, InitializeRatekeeperRequest,
        },
        settings::EncryptionMode,
        worker::{RegisterWorkerRequest, WorkerInterface},
    },
    reply::{ReplyPromise, Request},
    uid::Uid,
};
use futures::{
    FutureExt,
    future::{pending, select},
};

use super::{chairs::chair, seats::Switch};
use crate::controller::{
    court::{ClientNews, Court},
    noticeboard::Noticeboard,
};

const MIGRATOR_MARK: u64 = 869_199;

#[derive(Clone, Debug)]
pub struct Dossier {
    pub id: Uid,
    pub locality: LocalityData,
    pub wait_failure: RequestStream,
    pub halt: RequestStream,
}

#[derive(Clone, Debug)]
pub struct Order {
    pub id: Uid,
    pub epoch: i64,
    pub encryption: EncryptionMode,
    pub joining: Endurance,
}

pub struct Journal {
    pub label: &'static CStr,
    pub recruit_label: &'static CStr,
    pub datacenter_label: &'static CStr,
    pub milestone: fn(Milestone) -> Option<&'static CStr>,
    pub recruit: &'static CStr,
    pub recruited: &'static CStr,
    pub relieved: &'static CStr,
    pub lost: &'static CStr,
    pub seated: &'static CStr,
    pub abbreviation: &'static CStr,
    pub recruiting: &'static CStr,
    pub turned_away: &'static CStr,
    pub registered: &'static CStr,
    pub previous: &'static CStr,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Farewell {
    Halted,
    Silent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pace {
    Throttled,
    Immediate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recall {
    Possible,
    Impossible,
}

#[derive(Clone, Copy)]
pub struct Conduct {
    pub joining: &'static Knob<f64>,
    pub role: Role,
    pub required: Stage,
    pub reaction: &'static Knob<f64>,
    pub farewell: Farewell,
    pub pace: Pace,
    pub recall: Recall,
}

pub trait Post: 'static {
    type Interface: Clone + 'static;
    const OFFICE: Office;
    const JOURNAL: Journal;
    const CONDUCT: Conduct;

    fn holder(news: &ServerDbInfo) -> Option<&Self::Interface>;
    fn registering(request: &RegisterWorkerRequest) -> Option<&Self::Interface>;
    fn dossier(interface: &Self::Interface) -> Dossier;
    fn seat(news: &mut ServerDbInfo, holder: Option<Self::Interface>);
    fn halt(network: NativeNetwork, dossier: Dossier, requester: Uid) -> Operation<Void>;
    fn recruit(
        network: NativeNetwork,
        worker: &WorkerInterface,
        order: Order,
    ) -> Operation<Self::Interface>;

    fn publish(court: &Court, holder: Option<Self::Interface>) {
        court.publish(|news| Self::seat(news, holder));
    }

    fn fresh_id() -> Uid {
        Uid::random()
    }

    fn charter(_court: &Rc<Court>) -> Option<Operation<License>> {
        None
    }

    fn epoch(_court: &Rc<Court>) -> Option<Operation<i64>> {
        None
    }

    fn license(_court: &Court) -> License {
        License::Granted
    }

    fn license_change(_court: &Court) -> Operation<()> {
        pending().boxed_local()
    }

    fn revocation(_court: &Court) -> Operation<()> {
        pending().boxed_local()
    }

    fn disband(_court: &Rc<Court>) {}
}

fn asked<Q: Request + 'static>(
    network: NativeNetwork,
    stream: &RequestStream,
    joining: Endurance,
    request: impl Fn(ReplyPromise<Q::Reply>) -> Q + 'static,
) -> Operation<Q::Reply>
where
    Q::Reply: Clone + 'static,
{
    let place = network.station().place(stream);
    insist_unless_failed(network, place, joining, request).boxed_local()
}

fn halted<Q: Request<Reply = Void> + 'static>(
    network: NativeNetwork,
    halt: RequestStream,
    request: impl Fn(ReplyPromise<Void>) -> Q + 'static,
) -> Operation<Void> {
    let place = network.station().place(&halt);
    insist(network, place, request).boxed_local()
}

fn quiet(
    started: &'static CStr,
    failed: &'static CStr,
    milestone: Milestone,
) -> Option<&'static CStr> {
    match milestone {
        Milestone::Searching => Some(started),
        Milestone::Failed(_) => Some(failed),
        Milestone::Waiting | Milestone::Opened | Milestone::Vacant | Milestone::Declined => None,
    }
}

const fn conduct(role: Role, joining: &'static Knob<f64>, reaction: &'static Knob<f64>) -> Conduct {
    Conduct {
        role,
        joining,
        required: Stage::AcceptingCommits,
        reaction,
        farewell: Farewell::Halted,
        pace: Pace::Throttled,
        recall: Recall::Possible,
    }
}

pub struct DataDistributor;
pub struct Ratekeeper;
pub struct ConsistencyScan;
pub struct EncryptKeyProxy;
pub struct BlobManager;
pub struct BlobMigrator;

impl Post for DataDistributor {
    type Interface = DataDistributorInterface;
    const OFFICE: Office = Office::DataDistributor;
    const CONDUCT: Conduct = conduct(
        Role::DataDistributor,
        &table::WAIT_FOR_DISTRIBUTOR_JOIN_DELAY,
        &table::DD_FAILURE_TIME,
    );
    const JOURNAL: Journal = Journal {
        label: c"DDID",
        recruit_label: c"DDID",
        datacenter_label: c"DcID",
        milestone: |milestone| {
            quiet(
                c"CCStartDataDistributor",
                c"CCDataDistributorRecruitError",
                milestone,
            )
        },
        recruit: c"CCRecruitDataDistributor",
        recruited: c"CCDataDistributorRecruited",
        relieved: c"CCHaltDataDistributorAfterRecruit",
        lost: c"CCDataDistributorDied",
        seated: c"CCDD_SetInf",
        abbreviation: c"DDID",
        recruiting: c"RecruitingDDID",
        turned_away: c"CCHaltRegisteringDataDistributor",
        registered: c"CCRegisterDataDistributor",
        previous: c"CCHaltPreviousDataDistributor",
    };

    fn holder(news: &ServerDbInfo) -> Option<&DataDistributorInterface> {
        news.distributor.as_ref()
    }

    fn registering(request: &RegisterWorkerRequest) -> Option<&DataDistributorInterface> {
        request.distributor.as_ref()
    }

    fn dossier(interface: &DataDistributorInterface) -> Dossier {
        Dossier {
            id: interface.id,
            locality: interface.locality.clone(),
            wait_failure: interface.wait_failure.clone(),
            halt: interface.halt.clone(),
        }
    }

    fn seat(news: &mut ServerDbInfo, holder: Option<DataDistributorInterface>) {
        news.distributor = holder;
    }

    fn halt(network: NativeNetwork, dossier: Dossier, requester: Uid) -> Operation<Void> {
        halted(network, dossier.halt, move |reply| {
            HaltDataDistributorRequest { requester, reply }
        })
    }

    fn recruit(
        network: NativeNetwork,
        worker: &WorkerInterface,
        order: Order,
    ) -> Operation<DataDistributorInterface> {
        let joining = order.joining;
        asked(network, &worker.data_distributor, joining, move |reply| {
            InitializeDataDistributorRequest {
                id: order.id,
                reply,
            }
        })
    }
}

impl Post for Ratekeeper {
    type Interface = RatekeeperInterface;
    const OFFICE: Office = Office::Ratekeeper;
    const CONDUCT: Conduct = conduct(
        Role::Ratekeeper,
        &table::WAIT_FOR_RATEKEEPER_JOIN_DELAY,
        &table::RATEKEEPER_FAILURE_TIME,
    );
    const JOURNAL: Journal = Journal {
        label: c"RKID",
        recruit_label: c"RKID",
        datacenter_label: c"DcID",
        milestone: |milestone| quiet(c"CCStartRatekeeper", c"CCRatekeeperRecruitError", milestone),
        recruit: c"CCRecruitRatekeeper",
        recruited: c"CCRatekeeperRecruited",
        relieved: c"CCHaltRatekeeperAfterRecruit",
        lost: c"CCRatekeeperDied",
        seated: c"CCRK_SetInf",
        abbreviation: c"RKID",
        recruiting: c"RecruitingRKID",
        turned_away: c"CCHaltRegisteringRatekeeper",
        registered: c"CCRegisterRatekeeper",
        previous: c"CCHaltPreviousRatekeeper",
    };

    fn holder(news: &ServerDbInfo) -> Option<&RatekeeperInterface> {
        news.ratekeeper.as_ref()
    }

    fn registering(request: &RegisterWorkerRequest) -> Option<&RatekeeperInterface> {
        request.ratekeeper.as_ref()
    }

    fn dossier(interface: &RatekeeperInterface) -> Dossier {
        Dossier {
            id: interface.id,
            locality: interface.locality.clone(),
            wait_failure: interface.wait_failure.clone(),
            halt: interface.halt.clone(),
        }
    }

    fn seat(news: &mut ServerDbInfo, holder: Option<RatekeeperInterface>) {
        news.ratekeeper = holder;
    }

    fn halt(network: NativeNetwork, dossier: Dossier, requester: Uid) -> Operation<Void> {
        halted(network, dossier.halt, move |reply| HaltRatekeeperRequest {
            requester,
            reply,
        })
    }

    fn recruit(
        network: NativeNetwork,
        worker: &WorkerInterface,
        order: Order,
    ) -> Operation<RatekeeperInterface> {
        let joining = order.joining;
        asked(network, &worker.ratekeeper, joining, move |reply| {
            InitializeRatekeeperRequest {
                id: order.id,
                reply,
            }
        })
    }
}

impl Post for ConsistencyScan {
    type Interface = ConsistencyScanInterface;
    const OFFICE: Office = Office::ConsistencyScan;
    const CONDUCT: Conduct = Conduct {
        farewell: Farewell::Silent,
        pace: Pace::Immediate,
        ..conduct(
            Role::ConsistencyScan,
            &table::WAIT_FOR_CONSISTENCYSCAN_JOIN_DELAY,
            &table::CONSISTENCYSCAN_FAILURE_TIME,
        )
    };
    const JOURNAL: Journal = Journal {
        label: c"CKID",
        recruit_label: c"CSID",
        datacenter_label: c"DcID",
        milestone: |milestone| {
            Some(match milestone {
                Milestone::Waiting => c"CCMonitorConsistencyScanWaitingForRecovery",
                Milestone::Opened => c"CCMonitorConsistencyScan",
                Milestone::Vacant => c"CCMonitorConsistencyScanStarting",
                Milestone::Searching => c"CCStartConsistencyScan",
                Milestone::Declined => c"CCConsistencyScanRecruitEmpty",
                Milestone::Failed(_) => c"CCConsistencyScanRecruitError",
            })
        },
        recruit: c"CCRecruitConsistencyScan",
        recruited: c"CCConsistencyScanRecruited",
        relieved: c"CCHaltConsistencyScanAfterRecruit",
        lost: c"CCMonitorConsistencyScanDied",
        seated: c"CCCK_SetInf",
        abbreviation: c"CSID",
        recruiting: c"RecruitingCSID",
        turned_away: c"CCHaltRegisteringConsistencyScan",
        registered: c"CCRegisterConsistencyScan",
        previous: c"CCHaltPreviousConsistencyScan",
    };

    fn holder(news: &ServerDbInfo) -> Option<&ConsistencyScanInterface> {
        news.consistency_scan.as_ref()
    }

    fn registering(request: &RegisterWorkerRequest) -> Option<&ConsistencyScanInterface> {
        request.consistency_scan.as_ref()
    }

    fn dossier(interface: &ConsistencyScanInterface) -> Dossier {
        Dossier {
            id: interface.id,
            locality: interface.locality.clone(),
            wait_failure: interface.wait_failure.clone(),
            halt: interface.halt.clone(),
        }
    }

    fn seat(news: &mut ServerDbInfo, holder: Option<ConsistencyScanInterface>) {
        news.consistency_scan = holder;
    }

    fn halt(network: NativeNetwork, dossier: Dossier, requester: Uid) -> Operation<Void> {
        halted(network, dossier.halt, move |reply| {
            HaltConsistencyScanRequest { requester, reply }
        })
    }

    fn recruit(
        network: NativeNetwork,
        worker: &WorkerInterface,
        order: Order,
    ) -> Operation<ConsistencyScanInterface> {
        let joining = order.joining;
        asked(network, &worker.consistency_scan, joining, move |reply| {
            InitializeConsistencyScanRequest {
                id: order.id,
                reply,
            }
        })
    }
}

impl Post for EncryptKeyProxy {
    type Interface = EncryptKeyProxyInterface;
    const OFFICE: Office = Office::EncryptKeyProxy;
    const CONDUCT: Conduct = Conduct {
        required: Stage::LockingState,
        pace: Pace::Immediate,
        ..conduct(
            Role::EncryptKeyProxy,
            &table::WAIT_FOR_ENCRYPT_KEY_PROXY_JOIN_DELAY,
            &table::ENCRYPT_KEY_PROXY_FAILURE_TIME,
        )
    };
    const JOURNAL: Journal = Journal {
        label: c"Id",
        recruit_label: c"Id",
        datacenter_label: c"DcId",
        milestone: |milestone| quiet(c"CCEKP_Start", c"CCEKP_RecruitError", milestone),
        recruit: c"CCEKP_Recruit",
        recruited: c"CCEKP_Recruited",
        relieved: c"CCEKP_HaltAfterRecruit",
        lost: c"CCEKP_Died",
        seated: c"CCEKP_SetInf",
        abbreviation: c"EPID",
        recruiting: c"RecruitingEPID",
        turned_away: c"CCHaltRegisteringEncryptKeyProxy",
        registered: c"CCRegisterEncryptKeyProxy",
        previous: c"CCHaltPreviousEncryptKeyProxy",
    };

    fn holder(news: &ServerDbInfo) -> Option<&EncryptKeyProxyInterface> {
        news.client.encrypt_key_proxy.as_ref()
    }

    fn registering(request: &RegisterWorkerRequest) -> Option<&EncryptKeyProxyInterface> {
        request.encrypt_key_proxy.as_ref()
    }

    fn dossier(interface: &EncryptKeyProxyInterface) -> Dossier {
        Dossier {
            id: interface.id,
            locality: interface.locality.clone(),
            wait_failure: interface.wait_failure.clone(),
            halt: interface.halt(),
        }
    }

    fn seat(news: &mut ServerDbInfo, holder: Option<EncryptKeyProxyInterface>) {
        news.client.encrypt_key_proxy = holder;
    }

    fn halt(network: NativeNetwork, dossier: Dossier, requester: Uid) -> Operation<Void> {
        halted(network, dossier.halt, move |reply| {
            HaltEncryptKeyProxyRequest { requester, reply }
        })
    }

    fn recruit(
        network: NativeNetwork,
        worker: &WorkerInterface,
        order: Order,
    ) -> Operation<EncryptKeyProxyInterface> {
        let joining = order.joining;
        asked(network, &worker.encrypt_key_proxy, joining, move |reply| {
            InitializeEncryptKeyProxyRequest {
                id: order.id,
                interface: Uid::default(),
                reply,
                encryption: order.encryption.clone(),
            }
        })
    }

    fn charter(court: &Rc<Court>) -> Option<Operation<License>> {
        let (mode, court) = (court.encryption.promised(), court.clone());
        let charter = async move {
            mode.await?;
            Ok(match court.needs_keys() {
                false => {
                    let idle = Event::info(c"EKPNotConfigured").unnamed();
                    court.voice().report(idle);
                    License::Withheld
                }
                true => License::Granted,
            })
        };
        Some(charter.boxed_local())
    }

    fn publish(court: &Court, holder: Option<EncryptKeyProxyInterface>) {
        let clients = ClientDbInfo {
            id: Uid::random(),
            encrypt_key_proxy: holder.clone(),
            ..ClientDbInfo::clone(&court.client_news.get().0)
        };
        court.publish(|news| Self::seat(news, holder));
        court.client_news.set(ClientNews(Rc::new(clients)));
    }
}

impl Post for BlobManager {
    type Interface = BlobManagerInterface;
    const OFFICE: Office = Office::BlobManager;
    const CONDUCT: Conduct = conduct(
        Role::BlobManager,
        &table::WAIT_FOR_BLOB_MANAGER_JOIN_DELAY,
        &table::BLOB_MANAGER_FAILURE_TIME,
    );
    const JOURNAL: Journal = Journal {
        label: c"BMID",
        recruit_label: c"BMID",
        datacenter_label: c"DcID",
        milestone: |milestone| {
            quiet(
                c"CCStartBlobManager",
                c"CCBlobManagerRecruitError",
                milestone,
            )
        },
        recruit: c"CCRecruitBlobManager",
        recruited: c"CCBlobManagerRecruited",
        relieved: c"CCHaltBlobManagerAfterRecruit",
        lost: c"CCBlobManagerDied",
        seated: c"CCBM_SetInf",
        abbreviation: c"BMID",
        recruiting: c"RecruitingBMID",
        turned_away: c"CCHaltRegisteringBlobManager",
        registered: c"CCRegisterBlobManager",
        previous: c"CCHaltPreviousBlobManager",
    };

    fn holder(news: &ServerDbInfo) -> Option<&BlobManagerInterface> {
        news.blob_manager.as_ref()
    }

    fn registering(request: &RegisterWorkerRequest) -> Option<&BlobManagerInterface> {
        request.blob_manager.as_ref()
    }

    fn dossier(interface: &BlobManagerInterface) -> Dossier {
        Dossier {
            id: interface.id,
            locality: interface.locality.clone(),
            wait_failure: interface.wait_failure.clone(),
            halt: interface.halt.clone(),
        }
    }

    fn seat(news: &mut ServerDbInfo, holder: Option<BlobManagerInterface>) {
        news.blob_manager = holder;
    }

    fn epoch(court: &Rc<Court>) -> Option<Operation<i64>> {
        Some(claim_epoch(Noticeboard::of(court)).boxed_local())
    }

    fn license(court: &Court) -> License {
        match court.granules.get() {
            Switch::On => License::Granted,
            Switch::Off => License::Withheld,
        }
    }

    fn license_change(court: &Court) -> Operation<()> {
        court.granules.next_change().boxed_local()
    }

    fn revocation(court: &Court) -> Operation<()> {
        Self::license_change(court)
    }

    fn disband(court: &Rc<Court>) {
        let news = court.news.get().0;
        let manager = Self::holder(&news).map(|manager| {
            let halt = manager.halt_granules.clone();
            let requester = court.id;
            halted(court.household.network.clone(), halt, move |reply| {
                HaltBlobGranulesRequest { requester, reply }
            })
        });
        let seat = court.seats.at(Office::BlobManager);
        manager.into_iter().for_each(|halting| seat.halt(halting));
        match court.restoring.get() {
            Switch::On => chair(Office::BlobMigrator).halt_holder(court),
            Switch::Off => {}
        }
    }

    fn halt(network: NativeNetwork, dossier: Dossier, requester: Uid) -> Operation<Void> {
        halted(network, dossier.halt, move |reply| HaltBlobManagerRequest {
            requester,
            reply,
        })
    }

    fn recruit(
        network: NativeNetwork,
        worker: &WorkerInterface,
        order: Order,
    ) -> Operation<BlobManagerInterface> {
        let joining = order.joining;
        asked(network, &worker.blob_manager, joining, move |reply| {
            InitializeBlobManagerRequest {
                id: order.id,
                epoch: order.epoch,
                reply,
            }
        })
    }
}

impl Post for BlobMigrator {
    type Interface = BlobMigratorInterface;
    const OFFICE: Office = Office::BlobMigrator;
    const CONDUCT: Conduct = Conduct {
        farewell: Farewell::Silent,
        recall: Recall::Impossible,
        ..conduct(
            Role::BlobMigrator,
            &table::WAIT_FOR_BLOB_MANAGER_JOIN_DELAY,
            &table::BLOB_MIGRATOR_FAILURE_TIME,
        )
    };
    const JOURNAL: Journal = Journal {
        label: c"MGID",
        recruit_label: c"MGID",
        datacenter_label: c"DcID",
        milestone: |milestone| {
            quiet(
                c"CCStartBlobMigrator",
                c"CCBlobMigratorRecruitError",
                milestone,
            )
        },
        recruit: c"CCRecruitBlobMigrator",
        recruited: c"CCBlobMigratorRecruited",
        relieved: c"CCHaltBlobMigratorAfterRecruit",
        lost: c"CCBlobMigratorDied",
        seated: c"CCMG_SetInf",
        abbreviation: c"MGID",
        recruiting: c"RecruitingMGID",
        turned_away: c"CCHaltRegisteringBlobMigrator",
        registered: c"CCRegisterBlobMigrator",
        previous: c"CCHaltPreviousBlobMigrator",
    };

    fn holder(news: &ServerDbInfo) -> Option<&BlobMigratorInterface> {
        news.blob_migrator.as_ref()
    }

    fn registering(request: &RegisterWorkerRequest) -> Option<&BlobMigratorInterface> {
        request.blob_migrator.as_ref()
    }

    fn dossier(interface: &BlobMigratorInterface) -> Dossier {
        Dossier {
            id: interface.id,
            locality: interface.locality.clone(),
            wait_failure: interface.wait_failure.clone(),
            halt: interface.halt.clone(),
        }
    }

    fn seat(news: &mut ServerDbInfo, holder: Option<BlobMigratorInterface>) {
        news.blob_migrator = holder;
    }

    fn fresh_id() -> Uid {
        Uid {
            second: MIGRATOR_MARK,
            ..Uid::random()
        }
    }

    fn license(court: &Court) -> License {
        match (court.granules.get(), court.restoring.get()) {
            (Switch::On, Switch::On) => License::Granted,
            _ => License::Withheld,
        }
    }

    fn license_change(court: &Court) -> Operation<()> {
        let granules = court.granules.next_change();
        let restoring = court.restoring.next_change();
        select(granules, restoring)
            .map(|changed| changed.factor_first().0)
            .boxed_local()
    }

    fn halt(network: NativeNetwork, dossier: Dossier, requester: Uid) -> Operation<Void> {
        halted(network, dossier.halt, move |reply| {
            HaltBlobMigratorRequest { requester, reply }
        })
    }

    fn recruit(
        network: NativeNetwork,
        worker: &WorkerInterface,
        order: Order,
    ) -> Operation<BlobMigratorInterface> {
        let joining = order.joining;
        asked(network, &worker.blob_migrator, joining, move |reply| {
            InitializeBlobMigratorRequest {
                id: order.id,
                reply,
            }
        })
    }
}
