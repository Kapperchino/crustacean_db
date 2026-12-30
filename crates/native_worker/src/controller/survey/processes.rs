use bytes::Bytes;
use crustacean_core::address::Address;
use crustacean_inspection::{correspondence::Chapter, notebook::Notebook};
use crustacean_native_database::blueprint::Plan;
use crustacean_runtime::{fault::Fault, host::Host};
use crustacean_status::{
    json::Object,
    process::{Condition, Failure, Process, Upkeep, moment},
    reading::{Field, Fields, Unreadable},
    roles::{CommitProxy, GrvProxy, Holder, Storage, Yardstick},
    survey::{Issues, Remarks, Subject, Survey},
};
use crustacean_wire::{
    address::RequestStream,
    domain::Flag,
    interface::{
        common::LocalityData,
        log::TLogInterface,
        log_system::{KnownTLog, TLogSet},
        worker::ProcessClass,
    },
    uid::Uid,
};

use super::{
    census::{Census, event_at},
    clerk::Clerk,
    moments::locally,
    staff::{Colleague, Staff, text},
    stock::Stocked,
};
use crate::{
    class::Class,
    controller::{banishment::Banishment, court::attribute},
};

const BLOCK_CACHE: i64 = 4 << 30;

#[derive(Default)]
pub struct Dossiers {
    pub storage: Vec<Vec<Chapter>>,
    pub logs: Vec<Vec<Chapter>>,
    pub commit_proxies: Vec<Vec<Chapter>>,
    pub grv_proxies: Vec<Vec<Chapter>>,
}

pub struct Settled<'a> {
    pub plan: &'a Plan,
    pub banned: &'a Banishment,
}

pub struct Chronicle<'a> {
    pub clerk: &'a Clerk,
    pub staff: &'a Staff,
    pub census: &'a Census,
    pub stock: &'a [Stocked],
    pub dossiers: &'a Dossiers,
    pub coordinators: &'a [Address],
    pub settled: Option<Settled<'a>>,
    pub healthy_zone: Option<Bytes>,
    pub versions_per_second: i64,
    pub logging_delay: f64,
}

pub fn chapter(dossier: &[Chapter], name: &str) -> Fields {
    let found = dossier.iter().find(|chapter| chapter.name == name);
    found
        .map(|chapter| chapter.fields.clone())
        .unwrap_or_default()
}

pub fn known_logs(sets: &[TLogSet]) -> impl Iterator<Item = &TLogInterface> {
    let logs = sets.iter().flat_map(|set| &set.logs);
    logs.filter_map(|known| known.interface.as_ref())
}

fn routers(sets: &[TLogSet]) -> impl Iterator<Item = &TLogInterface> {
    let routers = sets.iter().flat_map(|set| &set.log_routers);
    routers.filter_map(|known: &KnownTLog| known.interface.as_ref())
}

fn printed(locality: &LocalityData, name: &[u8]) -> Bytes {
    attribute(locality, name).unwrap_or(Bytes::from_static(b"[not set]"))
}

pub fn fields(locality: &LocalityData) -> Vec<Field> {
    let entries = locality.entries.iter();
    entries
        .filter_map(|entry| {
            let value = entry.value.clone()?;
            Some(Field {
                name: entry.key.clone(),
                value,
            })
        })
        .collect()
}

fn source(class: &ProcessClass) -> &'static str {
    match class.source {
        0 => "command_line",
        1 => "configure_auto",
        2 => "set_class",
        _ => "invalid",
    }
}

impl Chronicle<'_> {
    fn holder(&self, role: &str, stream: &RequestStream, id: Uid) -> Holder {
        Holder {
            address: text(self.staff.address(stream)),
            id: id.abbreviated().into(),
            role: Bytes::copy_from_slice(role.as_bytes()),
        }
    }

    fn heed(&self, remarks: Remarks) {
        let Remarks { reason, notices } = remarks;
        notices
            .into_iter()
            .for_each(|notice| self.clerk.report(notice));
        reason
            .into_iter()
            .for_each(|reason| self.clerk.lacks(reason));
    }

    fn insist(&self, remarks: Result<Remarks, Unreadable>) -> Result<(), Fault> {
        let (remarks, lapse) = match remarks {
            Ok(remarks) => (Some(remarks), None),
            Err(unreadable) => (None, Some(unreadable)),
        };
        remarks.into_iter().for_each(|remarks| self.heed(remarks));
        self.clerk.insists(lapse)
    }

    fn opened(&self) -> Survey {
        let colleagues = self.staff.colleagues.iter();
        let issues = colleagues.filter(|colleague| !colleague.issues.is_empty());
        let mut survey = Survey::new(
            issues
                .map(|colleague| Issues {
                    address: text(colleague.address()),
                    names: colleague.issues.clone(),
                })
                .collect(),
        );
        let open_errors = self.census.open_errors.iter();
        let open_errors = open_errors
            .filter_map(|(address, event)| Some((address, event.as_ref()?)))
            .filter(|(_, event)| !event.is_empty());
        open_errors.for_each(|(address, event)| {
            self.heed(survey.note_open_error(text(*address), event));
        });
        self.staff.colleagues.iter().for_each(|colleague| {
            let machine = attribute(colleague.locality(), b"machineid");
            let metrics = event_at(&self.census.processes, colleague.address());
            let start = event_at(&self.census.starts, colleague.address());
            self.heed(survey.note_memory(machine, &metrics, &start));
        });
        survey
    }

    fn has_granules(&self) -> bool {
        let settled = self.settled.as_ref();
        settled.is_some_and(|settled| settled.plan.configuration().numbers.blob_granules != 0)
    }

    fn leaders(&self) -> Vec<Holder> {
        let news = &self.staff.news;
        let master = news.master.get_commit_version();
        let controller = &news.controller.client.open_database;
        let offices = [
            news.distributor
                .as_ref()
                .map(|role| ("data_distributor", &role.wait_failure, role.id)),
            news.ratekeeper
                .as_ref()
                .map(|role| ("ratekeeper", &role.wait_failure, role.id)),
            news.blob_manager
                .as_ref()
                .filter(|_| self.has_granules())
                .map(|role| ("blob_manager", &role.wait_failure, role.id)),
            news.blob_migrator
                .as_ref()
                .filter(|_| self.has_granules())
                .map(|role| ("blob_migrator", &role.wait_failure, role.id)),
            news.consistency_scan
                .as_ref()
                .map(|role| ("consistency_scan", &role.wait_failure, role.id)),
            news.client
                .encrypt_key_proxy
                .as_ref()
                .map(|role| ("encrypt_key_proxy", &role.wait_failure, role.id)),
        ];
        let first = [
            ("master", &master, master.endpoint.token),
            ("cluster_controller", controller, controller.endpoint.token),
        ];
        first
            .into_iter()
            .chain(offices.into_iter().flatten())
            .map(|(role, stream, id)| self.holder(role, stream, id))
            .collect()
    }

    fn old_holders(&self) -> Vec<Holder> {
        let logs = &self.staff.news.log_system;
        let current = routers(&logs.log_sets).map(|router| ("router", router));
        let old = logs.old_logs.iter().flat_map(|old| {
            let logs = known_logs(&old.log_sets).map(|log| ("log", log));
            logs.chain(routers(&old.log_sets).map(|router| ("router", router)))
        });
        current
            .chain(old)
            .map(|(role, log)| self.holder(role, &log.peek, log.id))
            .collect()
    }

    fn note_transaction_roles(&self, survey: &mut Survey) -> Result<(), Fault> {
        let client = &self.staff.news.client;
        let commit_proxies = client.commit_proxies.iter();
        let commit_proxies = commit_proxies.zip(&self.dossiers.commit_proxies);
        commit_proxies
            .into_iter()
            .try_for_each(|(proxy, dossier)| {
                let id = proxy.commit.endpoint.token;
                let holder = self.holder("commit_proxy", &proxy.commit, id);
                let events = CommitProxy {
                    latency: chapter(dossier, "CommitLatencyMetrics"),
                    latency_bands: chapter(dossier, "CommitLatencyBands"),
                    batching_window: chapter(dossier, "CommitBatchingWindowSize"),
                };
                self.insist(survey.note_commit_proxy(holder, &events))
            })?;
        let grv_proxies = client.grv_proxies.iter().zip(&self.dossiers.grv_proxies);
        grv_proxies.into_iter().try_for_each(|(proxy, dossier)| {
            let id = proxy.get_read_version.endpoint.token;
            let holder = self.holder("grv_proxy", &proxy.get_read_version, id);
            let events = GrvProxy {
                latency: chapter(dossier, "GRVLatencyMetrics"),
                batch_latency: chapter(dossier, "GRVBatchLatencyMetrics"),
                latency_bands: chapter(dossier, "GRVLatencyBands"),
            };
            self.insist(survey.note_grv_proxy(holder, &events))
        })
    }

    fn note_keepers(&self, survey: &mut Survey) -> Result<(), Fault> {
        let logs = known_logs(&self.staff.news.log_system.log_sets);
        let mut logs = logs.zip(&self.dossiers.logs);
        logs.try_for_each(|(log, dossier)| {
            let holder = self.holder("log", &log.peek, log.id);
            self.insist(survey.note_log(holder, &chapter(dossier, "TLogMetrics")))
        })?;
        let mut storage = self.stock.iter().zip(&self.dossiers.storage);
        storage.try_for_each(|(stocked, dossier)| {
            let server = &stocked.server;
            let holder = self.holder("storage", &server.get_value, server.id);
            let events = Storage {
                purpose: stocked.purpose(),
                metadata: stocked.describe_metadata(),
                metrics: chapter(dossier, "StorageMetrics"),
                read_latency: chapter(dossier, "ReadLatencyMetrics"),
                read_latency_bands: chapter(dossier, "ReadLatencyBands"),
                busiest_read: chapter(dossier, "BusiestReadTag"),
                busiest_write: chapter(dossier, "BusiestWriteTag"),
                rocksdb: chapter(dossier, "RocksDBMetrics"),
            };
            let yardstick = Yardstick {
                newest_log_version: 0,
                unlogged_versions: self.logging_delay * self.versions_per_second as f64,
                versions_per_second: self.versions_per_second,
                block_cache_limit: BLOCK_CACHE,
            };
            self.insist(survey.note_storage(holder, &events, yardstick))
        })
    }

    fn note_colleague(&self, survey: &mut Survey, colleague: &Colleague) {
        let locality = colleague.locality();
        let address = colleague.address();
        let zone = attribute(locality, b"zoneid");
        let is_spared = self.healthy_zone.is_some() && self.healthy_zone == zone;
        let error = event_at(&self.census.errors, address);
        let class = &colleague.details.class;
        let process = Process {
            address: text(address),
            upkeep: match is_spared {
                true => Upkeep::UnderMaintenance,
                false => Upkeep::Normal,
            },
            locality: fields(locality),
            metrics: event_at(&self.census.processes, address),
            start: event_at(&self.census.starts, address),
            machine: event_at(&self.census.machines, address),
            network: event_at(&self.census.networks, address),
            failure: (!error.is_empty()).then(|| Failure {
                moment: locally(moment(&error)),
                event: error,
            }),
            excluded: self.settled.as_ref().map(|settled| {
                let banned = settled.banned;
                banned.names_worker(&colleague.contact, locality)
            }),
            class: Class::coded(class.class).name().into(),
            class_source: source(class).into(),
            condition: match colleague.details.degraded {
                Flag::On => Condition::Degraded,
                Flag::Off => Condition::Sound,
            },
        };
        let remarks = survey.note_process(Subject {
            place: &text(address),
            name: &printed(locality, b"processid"),
            machine: &attribute(locality, b"machineid"),
            process: &process,
        });
        self.heed(remarks);
    }

    pub fn describe(&self) -> Result<Object, Fault> {
        let mut survey = self.opened();
        let holders = self.leaders().into_iter().chain(self.old_holders());
        holders.for_each(|holder| survey.note_holder(holder));
        self.coordinators
            .iter()
            .for_each(|address| survey.note_coordinator(text(*address)));
        self.note_transaction_roles(&mut survey)?;
        self.note_keepers(&mut survey)?;
        self.staff.news.resolvers.iter().for_each(|resolver| {
            survey.note_holder(self.holder("resolver", &resolver.resolve, resolver.id));
        });
        let colleagues = self.staff.colleagues.iter();
        colleagues.for_each(|colleague| self.note_colleague(&mut survey, colleague));
        Ok(survey.processes().clone())
    }
}
