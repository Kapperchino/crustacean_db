use std::{collections::VecDeque, ops::RangeInclusive};

use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    host::Host,
};

use crate::{
    address::Servers,
    configuration::Extent,
    grievance::{Accusations, HealthReport, Ledger},
    incumbents::RemoteHealth,
    worker::Candidacy,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SatelliteWatch {
    Ignored,
    Watched { complainers: usize, servers: usize },
}

impl SatelliteWatch {
    fn health(self, satellites: &Servers, accusations: [&Accusations; 2]) -> SatelliteHealth {
        match self {
            Self::Ignored => SatelliteHealth::Sound,
            Self::Watched {
                complainers,
                servers,
            } => {
                let suspects = accusations.into_iter().flat_map(|accusations| {
                    let accused = accusations.accused();
                    accused.filter(|server| accusations.count(server) >= complainers)
                });
                match suspects
                    .filter(|server| satellites.contains(server))
                    .count()
                {
                    count if count >= servers => SatelliteHealth::Degraded,
                    _ => SatelliteHealth::Sound,
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouterWatch {
    Ignored,
    Watched,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Complainers {
    Trusted,
    Dismissed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Authority {
    Advise,
    Act,
}

#[derive(Clone, Debug)]
pub struct Limits {
    pub complaint_lifetime: f64,
    pub minimum_age: f64,
    pub complainers: RangeInclusive<usize>,
    pub satellites: SatelliteWatch,
    pub routers: RouterWatch,
    pub exclusions: usize,
    pub failover: RangeInclusive<usize>,
    pub recovery_window: f64,
    pub recoveries: usize,
    pub excluded: Complainers,
    pub recover: Authority,
    pub fail_over: Authority,
    pub up_time: f64,
}

impl Limits {
    fn contradiction(&self) -> Event {
        Event::new(
            Severity::Warning,
            c"TriggerFailoverDueToDegradedServersInvalidConfig",
        )
        .once_per_second()
        .detail(c"Min", *self.failover.start())
        .detail(c"Max", *self.failover.end())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SatelliteHealth {
    #[default]
    Sound,
    Degraded,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Degradation {
    pub degraded: Servers,
    pub disconnected: Servers,
    pub satellite: SatelliteHealth,
}

impl Degradation {
    pub fn count(&self) -> usize {
        self.degraded.len() + self.disconnected.len()
    }

    fn describe(&self) -> Event {
        let listed = |servers: &Servers| {
            let names = servers.iter().map(|server| format!("{server} "));
            names.collect::<String>()
        };
        Event::info(c"ClusterControllerHealthMonitor")
            .by(Reporter::Nobody)
            .detail(c"DegradedServers", listed(&self.degraded))
            .detail(c"DisconnectedServers", listed(&self.disconnected))
            .detail(
                c"DegradedSatellite",
                i64::from(self.satellite == SatelliteHealth::Degraded),
            )
    }

    fn servers(&self) -> Servers {
        self.degraded.union(&self.disconnected).copied().collect()
    }

    fn touches(&self, servers: &Servers) -> bool {
        [&self.degraded, &self.disconnected]
            .into_iter()
            .any(|affected| !affected.is_disjoint(servers))
    }

    fn impairs(&self, system: &TransactionSystem, routers: RouterWatch) -> bool {
        let reach: &[&Servers] = match routers {
            RouterWatch::Watched => &[&system.core, &system.satellite_logs, &system.remote_routers],
            RouterWatch::Ignored => &[&system.core, &system.satellite_logs],
        };
        !self.degraded.is_disjoint(&system.core)
            || reach
                .iter()
                .any(|servers| !self.disconnected.is_disjoint(servers))
    }
}

#[derive(Clone, Debug, Default)]
pub struct TransactionSystem {
    pub core: Servers,
    pub satellite_logs: Servers,
    pub remote_routers: Servers,
}

#[derive(Clone, Debug)]
pub struct Surroundings {
    pub system: TransactionSystem,
    pub satellites: Servers,
    pub remote: Servers,
    pub extent: Extent,
    pub controller: Candidacy,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum RemoteMonitor {
    #[default]
    Idle,
    Running,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Remedy {
    Nothing,
    Recover { recent: usize },
    Hesitate { recent: usize },
    SuggestRecovery,
    FailOver,
    SuggestFailover { up_time: f64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Relief {
    None,
    ServerRecovered,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Inspection {
    pub remedy: Remedy,
    pub relief: Relief,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Damage {
    None,
    Elsewhere,
    System,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Harm {
    Tolerable,
    Local,
    Regional,
}

#[derive(Clone, Debug, Default)]
pub struct Warden {
    ledger: Ledger,
    degradation: Degradation,
    excluded: Servers,
    recoveries: VecDeque<f64>,
    remote_monitor: RemoteMonitor,
}

impl Warden {
    pub fn record(&mut self, report: &HealthReport, now: f64, host: &impl Host) {
        self.ledger.record(report, now, host);
    }

    pub fn note_recovery(&mut self, now: f64) {
        self.recoveries.push_back(now);
    }

    pub fn excluded(&self) -> &Servers {
        &self.excluded
    }

    pub fn ledger(&self) -> &Ledger {
        &self.ledger
    }

    pub fn degradation(&self) -> &Degradation {
        &self.degradation
    }

    pub fn recent_recoveries(&mut self, now: f64, window: f64) -> usize {
        self.recoveries.retain(|time| now - time <= window);
        self.recoveries.len()
    }

    pub fn start_remote_monitor(&mut self) {
        self.remote_monitor = RemoteMonitor::Running;
    }

    pub fn known_remote_health(&self, surroundings: &Surroundings) -> RemoteHealth {
        match self.remote_monitor {
            RemoteMonitor::Idle => RemoteHealth::Unhealthy,
            RemoteMonitor::Running => self.remote_health(surroundings),
        }
    }

    pub fn remote_health(&self, surroundings: &Surroundings) -> RemoteHealth {
        match surroundings.extent {
            Extent::ManyRegions if self.degradation.touches(&surroundings.remote) => {
                RemoteHealth::Unhealthy
            }
            _ => RemoteHealth::Healthy,
        }
    }

    pub fn inspect<H: Host>(
        &mut self,
        surroundings: &Surroundings,
        limits: &Limits,
        host: &H,
    ) -> Inspection {
        let now = host.now();
        self.degradation = self.assess(limits, &surroundings.satellites, host);
        let known = self.excluded.len();
        let servers = self.degradation.servers();
        self.excluded.retain(|server| servers.contains(server));
        let relief = match self.excluded.len() == known {
            true => Relief::None,
            false => Relief::ServerRecovered,
        };
        if self.degradation != Degradation::default() {
            host.report(self.degradation.describe());
        }
        let remedy = match self.harm(surroundings, limits, host) {
            Harm::Tolerable => Remedy::Nothing,
            Harm::Local => self.recover(servers, now, limits),
            Harm::Regional => match limits.fail_over {
                Authority::Act => Remedy::FailOver,
                Authority::Advise => Remedy::SuggestFailover {
                    up_time: limits.up_time,
                },
            },
        };
        Inspection { remedy, relief }
    }

    fn assess(&mut self, limits: &Limits, satellites: &Servers, host: &impl Host) -> Degradation {
        let now = host.now();
        self.ledger.expire(now, limits.complaint_lifetime, host);
        let degraded = self.ledger.degraded(now, limits.minimum_age);
        let disconnected = self.ledger.disconnected(now, limits.minimum_age);
        let satellite = limits
            .satellites
            .health(satellites, [&degraded, &disconnected]);
        let mut culprits = degraded.culprits();
        culprits.retain(|server| limits.complainers.contains(&degraded.count(server)));
        Degradation {
            degraded: culprits,
            disconnected: disconnected.culprits(),
            satellite,
        }
    }

    fn harm<H: Host>(&self, surroundings: &Surroundings, limits: &Limits, host: &H) -> Harm {
        let count = self.degradation.count();
        let damage = self.damage(surroundings, limits.routers);
        match (damage, self.degradation.satellite, surroundings.extent) {
            (Damage::System, _, _) if count <= limits.exclusions => Harm::Local,
            (_, _, Extent::OneRegion) | (Damage::None, SatelliteHealth::Sound, _) => {
                Harm::Tolerable
            }
            _ if limits.failover.is_empty() => {
                host.report(limits.contradiction());
                Harm::Tolerable
            }
            _ if self.degradation.touches(&surroundings.remote) => Harm::Tolerable,
            (_, SatelliteHealth::Degraded, _) => Harm::Regional,
            (Damage::System, _, _) if limits.failover.contains(&count) => Harm::Regional,
            _ => Harm::Tolerable,
        }
    }

    fn damage(&self, surroundings: &Surroundings, routers: RouterWatch) -> Damage {
        let impaired = self.degradation.impairs(&surroundings.system, routers);
        match (self.degradation.count(), surroundings.controller) {
            (0, _) => Damage::None,
            (_, Candidacy::Eligible) if impaired => Damage::System,
            _ => Damage::Elsewhere,
        }
    }

    fn recover(&mut self, servers: Servers, now: f64, limits: &Limits) -> Remedy {
        let recent = self.recent_recoveries(now, limits.recovery_window);
        match (limits.recover, recent < limits.recoveries) {
            (Authority::Advise, _) => {
                self.excluded.clear();
                Remedy::SuggestRecovery
            }
            (Authority::Act, false) => Remedy::Hesitate { recent },
            (Authority::Act, true) => {
                self.excluded = servers;
                self.review_complaints(limits.excluded);
                Remedy::Recover { recent }
            }
        }
    }

    fn review_complaints(&mut self, complainers: Complainers) {
        match complainers {
            Complainers::Trusted => {}
            Complainers::Dismissed => self.ledger.dismiss(&self.excluded),
        }
    }
}
