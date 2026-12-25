use std::ffi::CStr;

use crustacean_core::address::{Address, Contact, Servers};
use crustacean_runtime::{
    event::{Event, Repetition, Reporter, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{pending, select},
};

use crate::neighborhood::{Location, Neighborhood, Quarter};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recovery {
    Unfinished,
    AcceptingCommits,
    RemoteLogsRecruited,
}

impl From<i32> for Recovery {
    fn from(state: i32) -> Self {
        match state {
            7 | 9 => Self::RemoteLogsRecruited,
            6.. => Self::AcceptingCommits,
            _ => Self::Unfinished,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scrutiny {
    Usual,
    Extensive,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Controller {
    Unknown,
    Known,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bearings {
    pub recovery: Recovery,
    pub scrutiny: Scrutiny,
    pub controller: Controller,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Duty {
    Idle,
    Check,
}

impl Bearings {
    pub fn duty(self) -> Duty {
        match (self.controller, self.scrutiny, self.recovery) {
            (Controller::Unknown, _, _)
            | (Controller::Known, Scrutiny::Usual, Recovery::Unfinished) => Duty::Idle,
            _ => Duty::Check,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Latencies {
    pub samples: u64,
    pub least: f64,
    pub most: f64,
    pub mean: f64,
    pub median: f64,
    pub near: f64,
    pub satellite: f64,
}

#[derive(Clone, Copy, Debug)]
pub struct Peer {
    pub address: Address,
    pub last_logged: f64,
    pub last_connected: f64,
    pub timeouts: i32,
    pub failed_connections: i32,
    pub latencies: Latencies,
}

impl Peer {
    fn has_evidence(&self, limits: &Limits) -> bool {
        self.failed_connections != 0 || self.latencies.samples >= limits.samples
    }

    fn quiet_since(&self) -> f64 {
        match self.last_logged <= 0.0 {
            true => self.last_connected,
            false => self.last_logged,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Slowness {
    pub percentile: f64,
    pub latency: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClosedPeers {
    Ignored,
    Reported,
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub interval: f64,
    pub samples: u64,
    pub failed_connections: i32,
    pub timeout_share: f64,
    pub near: Slowness,
    pub satellite: Slowness,
    pub closed_peers: ClosedPeers,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Link {
    Unwatched,
    Near,
    ToSatellite,
    ToRemoteRouter,
    Extensive,
}

#[derive(Clone, Copy, Debug)]
struct Measure {
    slowness: Slowness,
    observed: f64,
}

impl Link {
    fn measure(self, limits: &Limits, latencies: &Latencies) -> Option<Measure> {
        match self {
            Self::Near => Some(Measure {
                slowness: limits.near,
                observed: latencies.near,
            }),
            Self::ToSatellite => Some(Measure {
                slowness: limits.satellite,
                observed: latencies.satellite,
            }),
            Self::Unwatched | Self::ToRemoteRouter | Self::Extensive => None,
        }
    }

    fn condition(self, peer: &Peer, limits: &Limits) -> Condition {
        let latencies = &peer.latencies;
        let slow = |measure: Measure| {
            measure.observed > measure.slowness.latency
                || f64::from(peer.timeouts) / latencies.samples as f64 > limits.timeout_share
        };
        match self {
            Self::Unwatched => Condition::Sound,
            _ if peer.failed_connections >= limits.failed_connections => Condition::Disconnected,
            _ if self.measure(limits, latencies).is_some_and(slow) => Condition::Degraded,
            _ => Condition::Sound,
        }
    }

    fn announced(self, location: Location, peer: &Address) -> Event {
        let detected = about(Severity::Info, c"HealthMonitorDetectDegradedPeer");
        let placed = detected.clone().detail(c"WorkerLocation", location as i64);
        let named = |event| naming(event, peer);
        match self {
            Self::Unwatched | Self::Near => named(detected),
            Self::ToSatellite => named(detected).detail(c"Satellite", 1i64),
            Self::ToRemoteRouter => named(placed).detail(c"RemoteLogRouter", 1i64),
            Self::Extensive => named(placed).detail(c"ExtensiveConnectivityCheck", 1i64),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Condition {
    Sound,
    Degraded,
    Disconnected,
}

fn about(severity: Severity, kind: &'static CStr) -> Event {
    Event::new(severity, kind).by(Reporter::Nobody)
}

fn naming(event: Event, peer: &Address) -> Event {
    event
        .detail(c"Peer", peer.to_string())
        .detail(c"PeerAddress", peer.to_string())
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Report {
    pub degraded: Vec<Address>,
    pub disconnected: Vec<Address>,
    pub recovered: Vec<Address>,
}

impl Report {
    pub fn is_empty(&self) -> bool {
        [&self.degraded, &self.disconnected, &self.recovered]
            .into_iter()
            .all(Vec::is_empty)
    }

    fn complains_about(&self, peer: &Address) -> bool {
        self.degraded.contains(peer) || self.disconnected.contains(peer)
    }
}

pub struct Round {
    pub worker: Contact,
    pub bearings: Bearings,
    pub neighborhood: Neighborhood,
    pub peers: Vec<Peer>,
    pub closed: Vec<Address>,
}

impl Round {
    pub fn check(&self, last: &Report, limits: &Limits, host: &impl Host) -> Report {
        let location = self.neighborhood.location(&self.worker);
        match (location, self.bearings.scrutiny) {
            (Location::Outside, Scrutiny::Usual) => Report::default(),
            _ => Checkup {
                round: self,
                location,
                limits,
                host,
            }
            .report(last),
        }
    }
}

struct Checkup<'a, H> {
    round: &'a Round,
    location: Location,
    limits: &'a Limits,
    host: &'a H,
}

impl<H: Host> Checkup<'_, H> {
    fn report(&self, last: &Report) -> Report {
        let mut report = Report::default();
        self.round
            .peers
            .iter()
            .filter(|peer| peer.has_evidence(self.limits))
            .for_each(|peer| match self.examine(peer) {
                Condition::Disconnected => report.disconnected.push(peer.address),
                Condition::Degraded => report.degraded.push(peer.address),
                Condition::Sound if last.complains_about(&peer.address) => {
                    let recovered = about(Severity::Info, c"HealthMonitorDetectRecoveredPeer");
                    self.host.report(naming(recovered, &peer.address));
                    report.recovered.push(peer.address);
                }
                Condition::Sound => {}
            });
        report.disconnected.extend(self.closed_peers());
        report
    }

    fn examine(&self, peer: &Peer) -> Condition {
        self.host
            .mention(about(Severity::Debug, c"PeerHealthMonitor"), |noticed| {
                let force = i64::from(self.round.bearings.scrutiny == Scrutiny::Extensive);
                let noticed = naming(noticed, &peer.address).detail(c"Force", force);
                self.measured(noticed, peer, Condition::Sound, Link::Near)
            });
        let link = self.link(&peer.address);
        let condition = link.condition(peer, self.limits);
        match condition {
            Condition::Sound => {}
            Condition::Degraded | Condition::Disconnected => {
                let announced = link.announced(self.location, &peer.address);
                self.host
                    .report(self.measured(announced, peer, condition, link));
            }
        }
        condition
    }

    fn measured(&self, event: Event, peer: &Peer, condition: Condition, link: Link) -> Event {
        let latencies = &peer.latencies;
        let summary = event
            .detail(c"Elapsed", self.host.now() - peer.quiet_since())
            .detail(
                c"Disconnected",
                i64::from(condition == Condition::Disconnected),
            )
            .detail(c"MinLatency", latencies.least)
            .detail(c"MaxLatency", latencies.most)
            .detail(c"MeanLatency", latencies.mean)
            .detail(c"MedianLatency", latencies.median);
        let checked = match link.measure(self.limits, latencies) {
            None => summary,
            Some(measure) => summary
                .detail(c"CheckedPercentile", measure.slowness.percentile)
                .detail(c"CheckedPercentileLatency", measure.observed),
        };
        checked
            .detail(c"PingCount", latencies.samples as i64)
            .detail(c"PingTimeoutCount", i64::from(peer.timeouts))
            .detail(
                c"ConnectionFailureCount",
                i64::from(peer.failed_connections),
            )
    }

    fn link(&self, peer: &Address) -> Link {
        let holds = |quarter| self.round.neighborhood.holds(quarter, peer);
        let Bearings {
            recovery, scrutiny, ..
        } = self.round.bearings;
        match (self.location, recovery, scrutiny) {
            (Location::Primary, _, _) if holds(Quarter::Primary) => Link::Near,
            (Location::Remote, _, _) if holds(Quarter::Remote) => Link::Near,
            (Location::Primary, _, _) if holds(Quarter::Satellite) => Link::ToSatellite,
            (Location::Primary | Location::Satellite, Recovery::RemoteLogsRecruited, _)
                if holds(Quarter::RemoteRouters) =>
            {
                Link::ToRemoteRouter
            }
            (_, _, Scrutiny::Extensive) if holds(Quarter::Primary) || holds(Quarter::Satellite) => {
                Link::Extensive
            }
            _ => Link::Unwatched,
        }
    }

    fn closed_peers(&self) -> Vec<Address> {
        match self.limits.closed_peers {
            ClosedPeers::Ignored => Vec::new(),
            ClosedPeers::Reported => {
                let peers: Servers = self.round.peers.iter().map(|peer| peer.address).collect();
                self.round
                    .closed
                    .iter()
                    .filter(|closed| !peers.contains(closed))
                    .filter(|closed| match self.link(closed) {
                        Link::Near | Link::ToSatellite | Link::ToRemoteRouter => true,
                        Link::Extensive | Link::Unwatched => false,
                    })
                    .inspect(|closed| {
                        let noticed = about(Severity::Info, c"HealthMonitorDetectRecentClosedPeer")
                            .repeated(Repetition::OncePerThirtySeconds);
                        self.host.report(naming(noticed, closed));
                    })
                    .copied()
                    .collect()
            }
        }
    }
}

pub trait Outlook {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn bearings(&self) -> Bearings;
    fn round(&self) -> Result<Round, Fault>;
    fn send(&self, report: &Report);
    fn changed(&self) -> Operation<()>;
}

pub async fn watched(outlook: impl Outlook, limits: Limits) -> Result<(), Fault> {
    let host = outlook.host();
    let mut last = Report::default();
    loop {
        let rest = match outlook.bearings().duty() {
            Duty::Idle => pending().boxed_local(),
            Duty::Check => {
                let rest = host.pause(limits.interval, Priority::DEFAULT_DELAY);
                last = outlook.round()?.check(&last, &limits, host);
                if !last.is_empty() {
                    outlook.send(&last);
                }
                rest
            }
        };
        select(rest, outlook.changed()).await.factor_first().0?;
    }
}
