use std::{
    cell::{OnceCell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_event_log::fields::Fields;
use crustacean_native_network::service::{Asked, Caller};
use crustacean_runtime::{event::Event, host::Host, priority::Priority};
use crustacean_wire::{
    address::RequestStream,
    domain::Flag,
    interface::{
        cluster::{ClientWorkerInterface, ProfilerRequest, RebootRequest, SetFailureInjection},
        common::Void,
        recruitment::*,
        tester::WorkloadRequest,
        worker::*,
    },
    reply::ReplyPromise,
    uid::Uid,
};
use crustacean_worker::role::Role;

use crate::{
    backup_worker, blob_manager, blob_migrator, blob_worker,
    commit_proxy::NativeCommitProxy,
    consistency_scan,
    distributor::office,
    doors::Doors,
    grv_proxy::NativeGrvProxy,
    household::{Household, Reboot},
    information, key_proxy,
    log::{hiring::NativeLogs, router},
    ratekeeper,
    resolver::NativeResolver,
    sequencer::NativeSequencer,
    snapshots::NativeSnapshots,
    storage::hiring::NativeStorage,
    suitability::{DistributorTrial, StorageTrial},
};

const MOST_FAILURE_WATCHES: usize = 250;
const HEAVY_REPLY: usize = 20_480;

#[derive(Default)]
pub struct Vigil(RefCell<VecDeque<Caller<Void>>>);

impl Vigil {
    pub fn join(&self, caller: Caller<Void>) {
        let mut watching = self.0.borrow_mut();
        watching.push_back(caller);
        let is_crowded = watching.len() > MOST_FAILURE_WATCHES;
        let released = is_crowded.then(|| watching.pop_front()).flatten();
        drop(watching);
        released
            .into_iter()
            .for_each(|caller| caller.answer(Ok(Void {})));
    }
}

pub fn watch_for_failure(doors: &Doors) -> RequestStream {
    let vigil = Vigil::default();
    doors.attend(
        Priority::DEFAULT_ENDPOINT,
        move |asked: Asked<ReplyPromise<Void>>| vigil.join(asked.caller),
    )
}

fn told(fields: Option<Fields>) -> EventFields {
    let fields = fields.unwrap_or_default();
    EventFields {
        fields: fields
            .iter()
            .map(|field| EventField {
                name: field.name.clone(),
                value: field.value.clone(),
            })
            .collect(),
    }
}

fn tell_event(household: &Household, asked: Asked<EventLogRequest>) {
    let EventLogRequest {
        wants_last_error,
        name,
        ..
    } = asked.request;
    let event = match wants_last_error {
        Flag::On => household.log.latest_error(),
        Flag::Off => household.log.latest(&String::from_utf8_lossy(&name)),
    };
    asked.caller.answer(Ok(told(event)));
}

fn reboot(household: &Household, request: RebootRequest) {
    let host = household.host();
    let suspending = Event::info(c"RebootRequestSuspendingProcess")
        .unnamed()
        .detail(c"Duration", i64::from(request.wait_for_duration));
    host.report(suspending);
    let validation = match request.check_data {
        Flag::Off => Ok(()),
        Flag::On => household.folder.request_validation(),
    };
    host.report(match validation {
        Ok(()) => Event::info(c"ProcessReboot").unnamed(),
        Err(error) => Event::error(c"ProcessRebootUnvalidated")
            .unnamed()
            .detail(c"Reason", error.to_string()),
    });
    household.reboot.settle(Ok(Reboot {
        seconds: request.wait_for_duration,
    }));
}

impl Doors {
    fn answer_heavily(&self) -> RequestStream {
        let heavy = Bytes::from(vec![b'.'; HEAVY_REPLY]);
        self.attend(Priority::WORKER, move |asked: Asked<LoadedPingRequest>| {
            let payload = match asked.request.load_reply {
                Flag::On => heavy.clone(),
                Flag::Off => Bytes::new(),
            };
            let id = asked.request.id;
            asked.caller.answer(Ok(LoadedReply { payload, id }));
        })
    }

    fn list_stores(&self) -> RequestStream {
        let household = self.0.clone();
        self.attend(
            Priority::DEFAULT_ENDPOINT,
            move |asked: Asked<DiskStoreRequest>| {
                let partial = asked.request.include_partial_stores;
                let stores = household.folder.stores(household.host());
                asked.caller.answer(
                    stores
                        .map(|stores| DiskStores {
                            stores: stores
                                .iter()
                                .filter(|store| {
                                    partial == Flag::On || store.is_complete(&household.folder)
                                })
                                .map(|store| store.id)
                                .collect(),
                        })
                        .map_err(|fault| fault.code),
                );
            },
        )
    }

    fn note_ping(&self) -> RequestStream {
        let household = self.0.clone();
        self.hear(Priority::WORKER, move |ping: CoordinationPing| {
            let noted = Event::info(c"CoordinationPing")
                .unnamed()
                .detail(c"CCID", ping.controller.abbreviated())
                .detail(c"TimeStep", ping.step);
            household.host().report(noted);
        })
    }

    fn follow_information(&self) -> RequestStream {
        let household = self.0.clone();
        let own = Rc::new(OnceCell::new());
        let known = own.clone();
        let place = self.attend(Priority::WORKER, move |asked| {
            information::receive(&household, known.get(), asked);
        });
        own.set(place.clone()).unwrap_or_default();
        place
    }

    pub fn open(&self, logs: &Rc<NativeLogs>, storage: &Rc<NativeStorage>) -> WorkerInterface {
        let logs = logs.clone();
        let storage = storage.clone();
        let distributing = self.clone();
        let routing = self.clone();
        let household = self.0.clone();
        let usual = Priority::DEFAULT_ENDPOINT;
        let events = household.clone();
        let rebooted = household.clone();
        let paced = household.clone();
        let recruiting = self.clone();
        let crowning = self.clone();
        let selling = self.clone();
        let (archiving, snapping, managing) = (self.clone(), self.clone(), self.clone());
        let migrating = self.clone();
        let snapshots = NativeSnapshots::open(&self.0);
        let (keeping, scanning, trading) = (self.clone(), self.clone(), self.clone());
        let guarding = self.clone();
        WorkerInterface {
            client: ClientWorkerInterface {
                reboot: self.hear(Priority::READ_SOCKET, move |request| {
                    reboot(&rebooted, request)
                }),
                profiler: self
                    .decline::<ProfilerRequest>("Profiler", ErrorCode::CLIENT_INVALID_OPERATION),
                set_failure_injection: self.decline::<SetFailureInjection>(
                    "FailureInjection",
                    ErrorCode::CLIENT_INVALID_OPERATION,
                ),
            },
            locality: household.locality.clone(),
            log: self.attend(Priority::WORKER, move |asked| logs.recruit(asked)),
            sequencer: self.attend(Priority::WORKER, move |asked| {
                NativeSequencer::recruit(&crowning, asked)
            }),
            commit_proxy: self.attend(Priority::WORKER, move |asked| {
                NativeCommitProxy::recruit(&trading, asked)
            }),
            grv_proxy: self.attend(Priority::WORKER, move |asked| {
                NativeGrvProxy::recruit(&selling, asked)
            }),
            data_distributor: match household.company.distributor {
                DistributorTrial::Refused => {
                    self.turn_away::<InitializeDataDistributorRequest>(Role::DataDistributor)
                }
                DistributorTrial::Moving => self.attend(Priority::WORKER, move |asked| {
                    office::recruit(&distributing, asked)
                }),
            },
            ratekeeper: self.attend(Priority::WORKER, move |asked| {
                ratekeeper::recruit(&keeping, asked)
            }),
            blob_manager: self.attend(Priority::WORKER, move |asked| {
                blob_manager::recruit(&managing, asked)
            }),
            blob_worker: self.attend(Priority::WORKER, move |asked| {
                blob_worker::recruit(&snapping, asked)
            }),
            consistency_scan: self.attend(Priority::WORKER, move |asked| {
                consistency_scan::recruit(&scanning, asked)
            }),
            blob_migrator: self.attend(Priority::WORKER, move |asked| {
                blob_migrator::recruit(&migrating, asked)
            }),
            resolver: self.attend(Priority::WORKER, move |asked| {
                NativeResolver::recruit(&recruiting, asked)
            }),
            storage: match household.company.storage {
                StorageTrial::Refused => {
                    self.turn_away::<InitializeStorageRequest>(Role::StorageServer)
                }
                StorageTrial::Redwood | StorageTrial::MemoryToo => {
                    self.attend(Priority::WORKER, move |asked| storage.recruit(asked))
                }
            },
            log_router: self.attend(Priority::WORKER, move |asked| {
                router::recruit(&routing, asked)
            }),
            debug_ping: self.answer_heavily(),
            coordination_ping: self.note_ping(),
            wait_failure: watch_for_failure(self),
            metrics_rate: self.hear(usual, move |rate: SetMetricsLogRateRequest| {
                let old = paced.logging_interval.get();
                let changed = Event::info(c"LoggingRateChange")
                    .unnamed()
                    .detail(c"OldDelay", old)
                    .detail(c"NewLogPS", i64::from(rate.logs_per_second));
                paced.host().report(changed);
                paced.logging_interval.set(match rate.logs_per_second {
                    0 => old,
                    logs => 1.0 / f64::from(logs),
                });
            }),
            event_log: self.attend(Priority::WORKER, move |asked| tell_event(&events, asked)),
            trace_batch: self.attend(usual, |asked: Asked<TraceBatchDumpRequest>| {
                asked.caller.answer(Ok(Void {}));
            }),
            tester: TesterInterface {
                recruitments: self.turn_away::<WorkloadRequest>(Role::Tester),
            },
            disk_stores: self.list_stores(),
            execute: self.decline::<ExecuteRequest>("Execute", ErrorCode::OPERATION_FAILED),
            snapshot: self.attend(Priority::WORKER, move |asked| snapshots.receive(asked)),
            backup: self.attend(Priority::WORKER, move |asked| {
                backup_worker::recruit(&archiving, asked)
            }),
            encrypt_key_proxy: self.attend(Priority::WORKER, move |asked| {
                key_proxy::recruit(&guarding, asked)
            }),
            database_info: self.follow_information(),
        }
    }

    pub fn id(worker: &WorkerInterface) -> Uid {
        worker.log.endpoint.token
    }
}
