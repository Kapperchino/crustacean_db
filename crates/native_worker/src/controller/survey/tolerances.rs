use crustacean_cluster_controller::class::{Fitness, ProcessClass, Role as Duty};
use crustacean_core::{address::Address, tag::Locality};
use crustacean_management::database_configuration::Configuration;
use crustacean_native_database::blueprint::Plan;
use crustacean_status::{
    logs::{Generation, Log, LogSet, Reach, Role, Seat, Span},
    tolerance::{Address as Place, Allowance, Circumstances, Maintenance, Placement},
    zones::{Candidate, Redundancy, Region},
};
use crustacean_wire::{
    domain::Flag,
    interface::log_system::{KnownTLog, TLogSet},
};

use super::staff::{Colleague, Staff, text};
use crate::controller::{banishment::Banishment, court::attribute};

pub struct Outlook<'a> {
    pub staff: &'a Staff,
    pub plan: &'a Plan,
    pub banned: &'a Banishment,
}

pub struct Prospects {
    pub maintenance: Maintenance,
    pub coordinators: i32,
    pub reachable: Vec<Address>,
    pub replicas_remaining: i32,
    pub log_tolerance: i32,
    pub replicated_regions: i32,
}

fn worst_satellites(configuration: &Configuration) -> i32 {
    let factors = configuration.regions.iter().flat_map(|region| {
        let usual = region.spread.replicas - region.spread.anti_quorum;
        let fallback = (region.fallback.usable_datacenters > 0)
            .then_some(region.fallback.replicas - region.fallback.anti_quorum);
        [Some(usual), fallback]
    });
    factors.flatten().min().unwrap_or_default()
}

fn allowance(configuration: &Configuration, replicated_regions: i32) -> Allowance {
    let numbers = &configuration.numbers;
    let logs = numbers.log_replicas - 1 - numbers.log_anti_quorum;
    let storage = numbers.storage_replicas - 1;
    let satellites = worst_satellites(configuration);
    let candidates = configuration.regions.iter();
    let candidates = candidates.filter(|region| region.priority >= 0).count();
    let is_spread = numbers.usable_regions > 1 && replicated_regions > 1;
    let whole_region = 1 + logs.max(satellites - 1).min(storage);
    let one_region = (logs + satellites).min(storage);
    match (satellites, is_spread, candidates) {
        (..=0, _, _) => Allowance {
            data: logs.min(storage),
            availability: logs.min(storage),
        },
        (_, false, _) => Allowance {
            data: one_region,
            availability: one_region,
        },
        (_, true, 2..) => Allowance {
            data: whole_region,
            availability: whole_region,
        },
        (_, true, _) => Allowance {
            data: whole_region,
            availability: one_region,
        },
    }
}

fn may_keep_logs(colleague: &Colleague) -> bool {
    let class = ProcessClass::from(i32::from(colleague.details.class.class));
    class.fitness(Duty::Log) < Fitness::Never
}

impl Outlook<'_> {
    fn spare_log_zones(&self) -> i32 {
        let configuration = self.plan.configuration();
        let numbers = &configuration.numbers;
        let regions = configuration.regions.iter().map(|region| Region {
            datacenter: region.datacenter.clone(),
            priority: region.priority,
            satellite_copies: region.spread.replicas,
            satellites: region
                .satellites
                .iter()
                .map(|satellite| satellite.datacenter.clone())
                .collect(),
        });
        let colleagues = self.staff.colleagues.iter();
        let candidates: Vec<Candidate> = colleagues
            .filter(|colleague| may_keep_logs(colleague))
            .filter(|colleague| {
                !self
                    .banned
                    .names_worker(&colleague.contact, colleague.locality())
            })
            .map(|colleague| Candidate {
                zone: attribute(colleague.locality(), b"zoneid").unwrap_or_default(),
                datacenter: attribute(colleague.locality(), b"dcid"),
            })
            .collect();
        Redundancy {
            storage_copies: numbers.storage_replicas,
            log_copies: numbers.log_replicas,
            remote_log_copies: numbers.remote_log_replicas,
            usable_regions: numbers.usable_regions,
            regions: regions.collect(),
        }
        .spare_log_zones(&candidates)
    }

    pub fn circumstances(&self, prospects: Prospects) -> Circumstances {
        let colleagues = self.staff.colleagues.iter();
        let reachable = prospects.reachable.into_iter();
        Circumstances {
            configured: allowance(self.plan.configuration(), prospects.replicated_regions),
            maintenance: prospects.maintenance,
            coordinators: prospects.coordinators,
            reachable_coordinators: reachable.map(|address| Place(text(address))).collect(),
            workers: colleagues
                .map(|colleague| Placement {
                    address: Place(text(colleague.address())),
                    zone: attribute(colleague.locality(), b"zoneid").unwrap_or_default(),
                })
                .collect(),
            spare_log_zones: self.spare_log_zones(),
            replicas_remaining: prospects.replicas_remaining,
            log_tolerance: prospects.log_tolerance,
        }
    }
}

fn log(staff: &Staff, known: &KnownTLog) -> Log {
    let seat = known.interface.as_ref().map(|log| {
        let address = staff.address(&log.peek);
        Seat {
            address: text(address),
            reach: match staff.at(address) {
                Some(_) => Reach::Reachable,
                None => Reach::Unreachable,
            },
        }
    });
    Log {
        id: known.id.first,
        seat,
    }
}

fn log_set(staff: &Staff, set: &TLogSet) -> LogSet {
    LogSet {
        logs: set.logs.iter().map(|known| log(staff, known)).collect(),
        role: match (set.is_local, set.locality) {
            (Flag::Off, _) => Role::Remote,
            (Flag::On, Locality::SATELLITE) => Role::Satellite,
            (Flag::On, _) => Role::Main,
        },
        copies: set.replication_factor,
        anti_quorum: set.write_anti_quorum,
    }
}

pub fn generations(staff: &Staff) -> Vec<Generation> {
    let logs = &staff.news.log_system;
    let sets = |sets: &[TLogSet]| sets.iter().map(|set| log_set(staff, set)).collect();
    let current = Generation {
        epoch: logs.epoch,
        span: Span::Current {
            begin: logs.recovered_at.map(|version| version.0),
        },
        sets: sets(&logs.log_sets),
    };
    let past = logs.old_logs.iter().map(|old| Generation {
        epoch: old.epoch,
        span: Span::Past {
            begin: old.epoch_begin.0,
            end: old.epoch_end.0,
        },
        sets: sets(&old.log_sets),
    });
    [current].into_iter().chain(past).collect()
}
