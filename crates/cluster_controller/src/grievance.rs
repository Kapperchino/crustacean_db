use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    ffi::CStr,
};

use crustacean_runtime::{
    event::{Event, Repetition, Reporter},
    host::Host,
};

use crate::address::{Address, Servers};

fn about(kind: &'static CStr, worker: &Address) -> Event {
    Event::info(kind)
        .by(Reporter::Nobody)
        .detail(c"Worker", worker.to_string())
}

fn between(kind: &'static CStr, worker: &Address, peer: &Address) -> Event {
    about(kind, worker)
        .detail(c"Peer", peer.to_string())
        .detail(c"PeerAddress", peer.to_string())
}

fn listed(peers: &[Address]) -> String {
    let names: Vec<String> = peers.iter().map(Address::to_string).collect();
    names.join(" ")
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Complaint {
    since: f64,
    refreshed: f64,
}

#[derive(Clone, Debug, Default, PartialEq)]
struct Complaints {
    peers: BTreeMap<Address, Complaint>,
}

impl Complaints {
    fn refresh(&mut self, peers: &[Address], now: f64) {
        peers.iter().for_each(|peer| {
            let complaint = self.peers.entry(*peer).or_insert(Complaint {
                since: now,
                refreshed: now,
            });
            complaint.refreshed = now;
        });
    }

    fn withdraw(&mut self, peers: &[Address]) {
        peers.iter().for_each(|peer| {
            self.peers.remove(peer);
        });
    }

    fn expire(&mut self, now: f64, lifetime: f64) -> Vec<Address> {
        let expired: Vec<Address> = self
            .peers
            .iter()
            .filter(|(_, complaint)| now - complaint.refreshed > lifetime)
            .map(|(peer, _)| *peer)
            .collect();
        self.withdraw(&expired);
        expired
    }

    fn lasting(&self, now: f64, minimum: f64) -> impl Iterator<Item = Address> {
        self.peers
            .iter()
            .filter(move |(_, complaint)| now - complaint.since >= minimum)
            .map(|(peer, _)| *peer)
    }
}

#[derive(Clone, Debug)]
pub struct HealthReport {
    pub worker: Address,
    pub degraded: Vec<Address>,
    pub disconnected: Vec<Address>,
    pub recovered: Vec<Address>,
}

impl HealthReport {
    fn has_complaints(&self) -> bool {
        !(self.degraded.is_empty() && self.disconnected.is_empty())
    }

    fn describe(&self) -> Event {
        Event::info(c"ClusterControllerUpdateWorkerHealth")
            .by(Reporter::Nobody)
            .detail(c"WorkerAddress", self.worker.to_string())
            .detail(c"DegradedPeers", listed(&self.degraded))
            .detail(c"DisconnectedPeers", listed(&self.disconnected))
            .detail(c"RecoveredPeers", listed(&self.recovered))
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
struct Grievances {
    degraded: Complaints,
    disconnected: Complaints,
}

impl Grievances {
    fn update(&mut self, report: &HealthReport, now: f64) {
        self.degraded.withdraw(&report.recovered);
        self.disconnected.withdraw(&report.recovered);
        self.degraded.refresh(&report.degraded, now);
        self.disconnected.refresh(&report.disconnected, now);
    }

    fn is_settled(&self) -> bool {
        self.degraded.peers.is_empty() && self.disconnected.peers.is_empty()
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Ledger {
    workers: BTreeMap<Address, Grievances>,
}

impl Ledger {
    pub fn record(&mut self, report: &HealthReport, now: f64, host: &impl Host) {
        host.report(report.describe());
        match self.workers.entry(report.worker) {
            Entry::Occupied(mut known) => {
                report.recovered.iter().for_each(|peer| {
                    let kind = c"ClusterControllerReceivedPeerRecovering";
                    let event = between(kind, &report.worker, peer);
                    host.report(event.repeated(Repetition::OncePerTenSeconds));
                });
                known.get_mut().update(report, now);
            }
            Entry::Vacant(unknown) if report.has_complaints() => {
                unknown.insert(Grievances::default()).update(report, now);
            }
            Entry::Vacant(_) => {}
        }
    }

    pub fn expire(&mut self, now: f64, lifetime: f64, host: &impl Host) {
        self.workers.iter_mut().for_each(|(worker, grievances)| {
            let expired = [&mut grievances.degraded, &mut grievances.disconnected]
                .map(|complaints| complaints.expire(now, lifetime));
            expired
                .iter()
                .flatten()
                .map(|peer| between(c"WorkerPeerHealthRecovered", worker, peer))
                .for_each(|event| host.report(event));
        });
        self.workers.retain(|worker, grievances| {
            let settled = grievances.is_settled();
            if settled {
                host.report(about(c"WorkerAllPeerHealthRecovered", worker));
            }
            !settled
        });
    }

    pub fn dismiss(&mut self, workers: &Servers) {
        self.workers.retain(|worker, _| !workers.contains(worker));
    }

    pub fn degraded(&self, now: f64, minimum: f64) -> Accusations {
        self.workers
            .iter()
            .flat_map(|(worker, grievances)| {
                let accused = grievances.degraded.lasting(now, minimum);
                accused.map(|accused| Accusation {
                    accused,
                    complainer: *worker,
                })
            })
            .collect()
    }

    pub fn disconnected(&self, now: f64, minimum: f64) -> Accusations {
        self.workers
            .iter()
            .flat_map(|(worker, grievances)| {
                let accused = grievances.disconnected.lasting(now, minimum);
                accused.map(|accused| Accusation {
                    accused,
                    complainer: *worker,
                })
            })
            .collect()
    }
}

pub struct Accusation {
    accused: Address,
    complainer: Address,
}

#[derive(Clone, Debug, Default)]
pub struct Accusations {
    complainers: BTreeMap<Address, Servers>,
}

impl Accusations {
    pub fn count(&self, accused: &Address) -> usize {
        self.complainers.get(accused).map_or(0, BTreeSet::len)
    }

    pub fn accused(&self) -> impl Iterator<Item = &Address> {
        self.complainers.keys()
    }

    pub fn culprits(&self) -> Servers {
        let mut ranked: Vec<(&Address, &Servers)> = self.complainers.iter().collect();
        ranked.sort_by_key(|(accused, complainers)| (Reverse(complainers.len()), **accused));
        ranked
            .into_iter()
            .fold(Servers::new(), |mut culprits, (accused, complainers)| {
                culprits.extend((!complainers.is_subset(&culprits)).then_some(*accused));
                culprits
            })
    }
}

impl FromIterator<Accusation> for Accusations {
    fn from_iter<I: IntoIterator<Item = Accusation>>(accusations: I) -> Self {
        accusations
            .into_iter()
            .fold(Self::default(), |mut all, accusation| {
                let complainers = all.complainers.entry(accusation.accused).or_default();
                complainers.insert(accusation.complainer);
                all
            })
    }
}
