use std::rc::Rc;

use crustacean_backup::{
    change::{Change, Kind},
    messages::Moment,
    restore::{
        applier::{ApplierLetter, Contents, Delivered, Rate, Shipment},
        asset::{Asset, Rebasing},
        controller::SampleLetter,
        duty::Mailbox,
        loader::{Cargo, LoadRequest, LoaderLetter, SendRequest},
        parsing::{Container, File, Source},
        role::{Novelty, Reply, Tenure},
        samples::Sample,
        worker::WorkerLetter,
    },
};
use crustacean_core::version::Version;
use crustacean_native_network::service::{Asked, Caller, Inbox};
use crustacean_runtime::{fault::Fault, host::Operation, priority::Priority};
use crustacean_wire::{
    domain::Flag,
    interface::restore::{
        LoadingParameters, RecruitRestoreRoleReply, RecruitRestoreRoleRequest, RestoreAsset,
        RestoreCommonReply, RestoreFinishRequest, RestoreLoadFileReply, RestoreLoadFileRequest,
        RestoreSamplesRequest, RestoreSendMutationsRequest, RestoreSimpleRequest,
        RestoreSystemInfoRequest, RestoreUpdateRateReply, RestoreUpdateRateRequest,
        RestoreVersionBatchRequest, RestoreVersionedMutationsRequest,
    },
    uid::Uid,
};
use futures::{FutureExt, future::select_all};

use crate::blob_manager::peers::official;

use super::loading::Peers;

const NO_ROW_VERSION: Version = Version(-1);

fn is_repeated(novelty: Novelty) -> Flag {
    match novelty {
        Novelty::New => Flag::Off,
        Novelty::Repeated => Flag::On,
    }
}

fn common(caller: Caller<RestoreCommonReply>, id: Uid) -> Reply<Novelty> {
    Box::new(move |novelty| {
        caller.answer(Ok(RestoreCommonReply {
            id,
            is_duplicated: is_repeated(novelty),
        }));
    })
}

fn tenure(terminate: Flag) -> Tenure {
    match terminate {
        Flag::On => Tenure::Ends,
        Flag::Off => Tenure::Continues,
    }
}

fn asset(asset: &RestoreAsset) -> Result<Asset, Fault> {
    Ok(Asset {
        id: official(asset.id),
        begin: asset.begin_version,
        end: asset.end_version,
        range: asset.range.clone(),
        file: asset.file_index,
        partition: asset.partition,
        name: asset.file_name.clone(),
        offset: asset.offset,
        length: asset.length,
        rebasing: Rebasing::new(asset.added_prefix.clone(), &asset.removed_prefix)?,
        batch: asset.batch_index,
    })
}

pub struct Origin {
    pub asset: RestoreAsset,
    pub is_range_file: Flag,
}

pub struct Invitation {
    pub request: RecruitRestoreRoleRequest,
    pub caller: Caller<RecruitRestoreRoleReply>,
}

const CHANGE_OVERHEAD: usize = 14;
const PRIORITY: Priority = Priority::LOAD_BALANCED_ENDPOINT;

fn file(parameters: &LoadingParameters) -> Result<File, Fault> {
    let asset = asset(&parameters.asset)?;
    Ok(File {
        source: match (parameters.is_range_file, asset.partition) {
            (Flag::On, _) => Source::Rows {
                version: parameters.range_version.unwrap_or(NO_ROW_VERSION),
            },
            (Flag::Off, 0..) => Source::PartitionedLog,
            (Flag::Off, _) => Source::Log,
        },
        block_bytes: parameters.block_size,
        container: Container {
            url: parameters.url.clone(),
            proxy: parameters.proxy.clone().unwrap_or_default(),
        },
        asset,
    })
}

fn shipment(request: &RestoreVersionedMutationsRequest) -> Result<Shipment, Fault> {
    let changes = request.mutations.iter().map(|logged| {
        let mutation = logged.mutation.expanded();
        Delivered {
            at: Moment {
                version: logged.version.version,
                sub: logged.version.sub,
            },
            bytes: (mutation.first.len() + mutation.second.len() + CHANGE_OVERHEAD) as i64,
            change: Change {
                kind: Kind(mutation.kind),
                first: mutation.first,
                second: mutation.second,
            },
        }
    });
    Ok(Shipment {
        batch: request.batch_index,
        asset: asset(&request.asset)?,
        index: request.message_index.0,
        changes: changes.collect(),
        contents: match request.is_range_file {
            Flag::On => Contents::Rows,
            Flag::Off => Contents::Logged,
        },
    })
}

pub struct WorkerInboxes {
    pub id: Uid,
    pub heartbeats: Inbox<RestoreSimpleRequest>,
    pub recruits: Inbox<RecruitRestoreRoleRequest>,
    pub endings: Inbox<RestoreSimpleRequest>,
}

#[derive(Clone)]
pub struct WorkerMail(pub Rc<WorkerInboxes>);

impl Mailbox for WorkerMail {
    type Letter = WorkerLetter<Invitation>;

    fn next(&self) -> Operation<Self::Letter> {
        let inboxes = self.0.clone();
        async move {
            let letters = [
                async {
                    let asked = inboxes.heartbeats.next().await?;
                    Ok(WorkerLetter::Heartbeat(common(asked.caller, inboxes.id)))
                }
                .boxed_local(),
                async {
                    let Asked { request, caller } = inboxes.recruits.next().await?;
                    Ok(WorkerLetter::Recruit(Invitation { request, caller }))
                }
                .boxed_local(),
                async {
                    inboxes
                        .endings
                        .next()
                        .await
                        .map(|_| WorkerLetter::Terminate)
                }
                .boxed_local(),
            ];
            let letter: Result<_, Fault> = select_all(letters).await.0;
            letter
        }
        .boxed_local()
    }
}

pub struct LoaderInboxes {
    pub id: Uid,
    pub peers: Peers,
    pub heartbeats: Inbox<RestoreSimpleRequest>,
    pub systems: Inbox<RestoreSystemInfoRequest>,
    pub loads: Inbox<RestoreLoadFileRequest>,
    pub sends: Inbox<RestoreSendMutationsRequest>,
    pub beginnings: Inbox<RestoreVersionBatchRequest>,
    pub batch_endings: Inbox<RestoreVersionBatchRequest>,
    pub finishes: Inbox<RestoreFinishRequest>,
}

#[derive(Clone)]
pub struct LoaderMail(pub Rc<LoaderInboxes>);

fn load(asked: Asked<RestoreLoadFileRequest>) -> LoaderLetter<Origin> {
    let Asked { request, caller } = asked;
    let RestoreLoadFileRequest {
        batch_index,
        parameters,
        ..
    } = request;
    let origin = Origin {
        asset: parameters.asset.clone(),
        is_range_file: parameters.is_range_file,
    };
    let file = file(&parameters);
    LoaderLetter::Load(file.map(|file| LoadRequest {
        batch: batch_index,
        file,
        origin,
        reply: Box::new(move |novelty| {
            caller.answer(Ok(RestoreLoadFileReply {
                parameters,
                is_duplicated: is_repeated(novelty),
            }));
        }),
    }))
}

impl Mailbox for LoaderMail {
    type Letter = LoaderLetter<Origin>;

    fn next(&self) -> Operation<Self::Letter> {
        let inboxes = self.0.clone();
        async move {
            let id = inboxes.id;
            let letters = [
                async {
                    let asked = inboxes.heartbeats.next().await?;
                    Ok(LoaderLetter::Heartbeat(common(asked.caller, id)))
                }
                .boxed_local(),
                async {
                    let Asked { request, caller } = inboxes.systems.next().await?;
                    inboxes.peers.meet(&request.information);
                    let versions = request.range_versions.into_iter();
                    let versions = versions.map(|known| (known.range, known.version));
                    Ok(LoaderLetter::Configure(
                        versions.collect(),
                        common(caller, id),
                    ))
                }
                .boxed_local(),
                async { inboxes.loads.next().await.map(load) }.boxed_local(),
                async {
                    let Asked { request, caller } = inboxes.sends.next().await?;
                    let routes = request.appliers.into_iter();
                    let routes = routes.map(|route| (route.begin, official(route.applier)));
                    Ok(LoaderLetter::Send(SendRequest {
                        batch: request.batch_index,
                        cargo: match request.use_range_file {
                            Flag::On => Cargo::Rows,
                            Flag::Off => Cargo::Logs,
                        },
                        routes: routes.collect(),
                        reply: common(caller, id),
                    }))
                }
                .boxed_local(),
                async {
                    let Asked { request, caller } = inboxes.beginnings.next().await?;
                    let reply = common(caller, id);
                    Ok(LoaderLetter::Initialize(request.batch_index, reply))
                }
                .boxed_local(),
                async {
                    let Asked { request, caller } = inboxes.batch_endings.next().await?;
                    let reply = common(caller, id);
                    Ok(LoaderLetter::FinishBatch(request.batch_index, reply))
                }
                .boxed_local(),
                async {
                    let Asked { request, caller } = inboxes.finishes.next().await?;
                    let reply = common(caller, id);
                    Ok(LoaderLetter::Finish(tenure(request.terminate), reply))
                }
                .boxed_local(),
            ];
            let letter: Result<_, Fault> = select_all(letters).await.0;
            letter
        }
        .boxed_local()
    }
}

pub struct ApplierInboxes {
    pub id: Uid,
    pub heartbeats: Inbox<RestoreSimpleRequest>,
    pub shipments: Inbox<RestoreVersionedMutationsRequest>,
    pub writes: Inbox<RestoreVersionBatchRequest>,
    pub rates: Inbox<RestoreUpdateRateRequest>,
    pub beginnings: Inbox<RestoreVersionBatchRequest>,
    pub finishes: Inbox<RestoreFinishRequest>,
}

#[derive(Clone)]
pub struct ApplierMail(pub Rc<ApplierInboxes>);

impl Mailbox for ApplierMail {
    type Letter = ApplierLetter;

    fn next(&self) -> Operation<ApplierLetter> {
        let inboxes = self.0.clone();
        async move {
            let id = inboxes.id;
            let letters = [
                async {
                    let asked = inboxes.heartbeats.next().await?;
                    Ok(ApplierLetter::Heartbeat(common(asked.caller, id)))
                }
                .boxed_local(),
                async {
                    let Asked { request, caller } = inboxes.shipments.next().await?;
                    let reply = common(caller, id);
                    Ok(ApplierLetter::Ship(shipment(&request), reply))
                }
                .boxed_local(),
                async {
                    let Asked { request, caller } = inboxes.writes.next().await?;
                    let reply = common(caller, id);
                    Ok(ApplierLetter::Write(request.batch_index, reply))
                }
                .boxed_local(),
                async {
                    let Asked { request, caller } = inboxes.rates.next().await?;
                    Ok(ApplierLetter::Rate(Rate {
                        batch: request.batch_index,
                        megabytes: request.write_megabytes,
                        reply: Box::new(move |remaining_megabytes| {
                            caller.answer(Ok(RestoreUpdateRateReply {
                                id,
                                remaining_megabytes,
                            }));
                        }),
                    }))
                }
                .boxed_local(),
                async {
                    let Asked { request, caller } = inboxes.beginnings.next().await?;
                    let reply = common(caller, id);
                    Ok(ApplierLetter::Initialize(request.batch_index, reply))
                }
                .boxed_local(),
                async {
                    let Asked { request, caller } = inboxes.finishes.next().await?;
                    let reply = common(caller, id);
                    Ok(ApplierLetter::Finish(tenure(request.terminate), reply))
                }
                .boxed_local(),
            ];
            let letter: Result<_, Fault> = select_all(letters).await.0;
            letter
        }
        .boxed_local()
    }
}

pub struct SampleMail(pub Rc<Inbox<RestoreSamplesRequest>>);

impl Mailbox for SampleMail {
    type Letter = SampleLetter;

    fn next(&self) -> Operation<SampleLetter> {
        let inbox = self.0.clone();
        async move {
            let Asked { request, caller } = inbox.next().await?;
            let samples = request.samples.into_iter().map(|sampled| Sample {
                key: sampled.key,
                bytes: sampled.size,
            });
            let id = request.id;
            Ok(SampleLetter {
                batch: request.batch_index,
                message: official(id),
                samples: samples.collect(),
                reply: Box::new(move |()| {
                    caller.answer(Ok(RestoreCommonReply {
                        id,
                        is_duplicated: Flag::Off,
                    }));
                }),
            })
        }
        .boxed_local()
    }
}

pub fn opened<Q: crustacean_wire::reply::Request + 'static>(
    network: &crustacean_native_network::station::NativeNetwork,
) -> Inbox<Q> {
    Inbox::open(network, PRIORITY)
}
