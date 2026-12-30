use crustacean_cluster_controller::{
    class::{Fitness, ProcessClass},
    configuration::{
        Backups, Configuration, Expectations, Extent, Region, Replication, Satellite, SatelliteMode,
    },
    locality::{Attribute, DATA_CENTER, Label},
    policy::Policy,
    scene::{Cluster, Controller, Lag, Patience, Preferences, Scene},
    selection::Effort,
    worker::{Candidacy, Disk, Health, Reach, Standing, Tenure, Worker, WorkerId, Workforce},
};
use crustacean_core::address::Contact;
use crustacean_management::database_configuration::{
    Configuration as Stored, Region as StoredRegion, Spread,
};
use crustacean_native_database::blueprint::Plan;
use crustacean_native_network::station::Native;
use crustacean_runtime::host::Host;
use crustacean_transport::station::Availability;
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::LocalityData,
        worker::{PriorityInfo, WorkerDetails, WorkerInterface},
    },
};

use super::{
    banishment::Banishment,
    court::{Court, Enrolled, Process, attribute},
};

const EXPECTATIONS: Expectations = Expectations {
    log: Fitness::Unset,
    log_router: Fitness::Unset,
    commit_proxy: Fitness::Unset,
    grv_proxy: Fitness::Unset,
    resolver: Fitness::Unset,
    effort: Effort {
        selections: 200,
        generations: 100,
    },
};
const FIRST_IMPRESSION: f64 = 1.0;
const STEADY_REBOOTS: i32 = 2;

struct NoPreferences;

impl Preferences for NoPreferences {
    fn prefer(&self, _data_centers: &[Label]) {}
}

struct Seen {
    process: Process,
    standing: Standing,
    details: WorkerDetails,
    priority: PriorityInfo,
    reach: Reach,
}

pub struct Picture {
    roll: Vec<Seen>,
    controller: LocalityData,
    master: Process,
    patience: Patience,
    plan: Plan,
    singletons: Vec<Process>,
    host: Native,
}

fn count(number: i32) -> usize {
    usize::try_from(number).unwrap_or_default()
}

fn policy(text: Option<&String>) -> Policy {
    text.and_then(|text| Policy::parse(text))
        .unwrap_or(Policy::UNCONSTRAINED)
}

fn locality(data: &LocalityData) -> crustacean_cluster_controller::locality::Locality<'_> {
    let entries = data.entries.iter().map(|entry| Attribute {
        name: &entry.key,
        value: entry.value.as_deref(),
    });
    entries.collect()
}

fn mode(spread: Spread, policy_text: Option<&String>) -> Option<SatelliteMode> {
    (spread.replicas > 0).then(|| SatelliteMode {
        replicas: count(spread.replicas),
        data_centers: count(spread.usable_datacenters),
        policy: policy(policy_text),
    })
}

fn region(stored: &StoredRegion) -> Region<'_> {
    let satellites = stored.satellites.iter().map(|satellite| Satellite {
        data_center: Some(&satellite.datacenter),
        priority: satellite.priority,
        logs: usize::try_from(satellite.logs).ok(),
    });
    Region {
        data_center: Some(&stored.datacenter),
        priority: stored.priority,
        satellite_logs: count(stored.satellite_logs),
        satellites: satellites.collect(),
        mode: mode(stored.spread, stored.policy.as_ref()),
        fallback: mode(stored.fallback, stored.fallback_policy.as_ref()),
    }
}

fn configuration(stored: &Stored) -> Configuration<'_> {
    let Stored {
        numbers,
        policies,
        regions,
    } = stored;
    let logs = numbers.desired_logs();
    let remote_logs = match numbers.remote_logs {
        ..0 => logs,
        remote_logs => remote_logs,
    };
    let remote_replicas = match numbers.remote_log_replicas {
        ..=0 => numbers.log_replicas,
        replicas => replicas,
    };
    Configuration {
        logs: Replication {
            required: count(numbers.log_replicas),
            wanted: count(logs),
            policy: policy(policies.log.as_ref()),
        },
        remote_logs: Replication {
            required: count(remote_replicas),
            wanted: count(remote_logs),
            policy: policy(policies.remote_log.as_ref().or(policies.log.as_ref())),
        },
        storage: policy(policies.storage.as_ref()),
        commit_proxies: count(numbers.desired_commit_proxies()),
        grv_proxies: count(numbers.desired_read_version_proxies()),
        resolvers: count(numbers.desired_resolvers()),
        log_routers: count(numbers.log_routers),
        backups: match numbers.backup_workers {
            0 => Backups::Disabled,
            _ => Backups::Enabled,
        },
        extent: match numbers.usable_regions {
            ..=1 => Extent::OneRegion,
            _ => Extent::ManyRegions,
        },
        regions: regions.iter().map(region).collect(),
    }
}

impl Picture {
    pub fn of(court: &Court, plan: Plan) -> Self {
        let is_early = court.host().now() - court.began < 2.0 * FIRST_IMPRESSION;
        let failures = court.household.network.failures();
        let reach = |enrolled: &Enrolled| {
            let place = court.host().place(&enrolled.details.worker.storage);
            let is_reachable =
                is_early || failures.of_endpoint(place.endpoint()) == Availability::Available;
            let is_steady = is_early || enrolled.reboots < STEADY_REBOOTS;
            match (is_reachable, is_steady) {
                (false, _) => Reach::Unreachable,
                (true, false) => Reach::Restarting,
                (true, true) => Reach::Steady,
            }
        };
        let roll = court.roll.borrow();
        let news = court.news.get().0;
        let process = |locality: &LocalityData| attribute(locality, b"processid");
        let banned = Banishment::declared(court.host(), &plan);
        let standing = |details: &WorkerDetails| {
            let contact = court.host().place(&details.worker.log).contact;
            match banned.names_worker(&contact, &details.worker.locality) {
                true => Standing::Excluded,
                false => Standing::Welcome,
            }
        };
        let singletons = [
            news.distributor
                .as_ref()
                .map(|role| process(&role.locality)),
            news.ratekeeper.as_ref().map(|role| process(&role.locality)),
            news.blob_manager
                .as_ref()
                .map(|role| process(&role.locality)),
            news.consistency_scan
                .as_ref()
                .map(|role| process(&role.locality)),
        ];
        Self {
            roll: roll
                .iter()
                .map(|(process, enrolled)| Seen {
                    process: process.clone(),
                    standing: standing(&enrolled.details),
                    details: enrolled.details.clone(),
                    priority: enrolled.priority.clone(),
                    reach: reach(enrolled),
                })
                .collect(),
            controller: court.household.locality.clone(),
            master: court.master.borrow().clone(),
            patience: court.patience(),
            plan,
            singletons: singletons.into_iter().flatten().collect(),
            host: court.host().clone(),
        }
    }

    fn worker<'a>(&'a self, index: usize) -> Worker<'a> {
        let Seen {
            process,
            standing,
            details,
            priority,
            reach,
        } = &self.roll[index];
        let id = details.worker.log.endpoint.token;
        Worker {
            index,
            process: process.as_deref(),
            id: WorkerId([id.first, id.second]),
            contact: self.host.place(&details.worker.log).contact,
            class: ProcessClass::from(i32::from(details.class.class)),
            reach: *reach,
            disk: match details.recovered_disk_files {
                Flag::On => Disk::Recovered,
                Flag::Off => Disk::Recovering,
            },
            health: match details.degraded {
                Flag::On => Health::Degraded,
                Flag::Off => Health::Sound,
            },
            standing: *standing,
            tenure: match self.singletons.contains(process) {
                true => Tenure::Singleton,
                false => Tenure::Free,
            },
            candidacy: match priority.is_excluded {
                Flag::On => Candidacy::Withdrawn,
                Flag::Off => Candidacy::Eligible,
            },
            locality: locality(&details.worker.locality),
        }
    }

    pub fn scene(&self) -> Scene<'_, Native> {
        let workers: Workforce = (0..self.roll.len())
            .map(|index| self.worker(index))
            .collect();
        let controller = locality(&self.controller);
        Scene {
            host: self.host.clone(),
            cluster: Cluster {
                workforce: workers,
                controller: Controller {
                    process: controller.label(b"processid"),
                    data_center: controller.label(DATA_CENTER),
                },
                master: self.master.as_deref(),
                lag: Lag::Unknown,
                version_difference: 0,
                patience: self.patience,
                remote_patience: self.patience,
            },
            configuration: configuration(self.plan.configuration()),
            expectations: EXPECTATIONS,
            preferences: Box::new(NoPreferences),
        }
    }

    pub fn contacts(&self) -> Vec<Contact> {
        let seen = self.roll.iter();
        seen.map(|seen| self.host.place(&seen.details.worker.log).contact)
            .collect()
    }

    pub fn details(&self, index: usize) -> &WorkerDetails {
        &self.roll[index].details
    }

    pub fn interfaces(&self, workers: &[&Worker]) -> Vec<WorkerInterface> {
        let workers = workers.iter();
        workers
            .map(|worker| self.details(worker.index).worker.clone())
            .collect()
    }
}
