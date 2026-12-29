use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_core::{
    address::UNKNOWN,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log_system::{
    history::{History, LogFormat, LogSet, Reach, Status, Uid as LogId},
    placement::{Placement, Realm},
    pops::{Drain, Goal, Kind, Log, Pops},
    roster::Attributes,
};
use crustacean_native_network::{
    service::Place,
    station::{Native, NativeNetwork},
};
use crustacean_runtime::{
    crew::Crew,
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        log::{TLogCommitRequest, TLogInterface, TLogPopRequest},
        log_system::{KnownTLog, LogSystemConfig, TLogSet},
    },
    uid::Uid,
};
use futures::FutureExt;

use crate::{
    epoch::{attributes, policy},
    histograms::Histograms,
    insistence::insist,
    outgoing::Logs,
    shipment::{Line, Shipment},
    voice::Voice,
};

const POP_DELAY: f64 = 1.0;

fn log_id(id: Uid) -> LogId {
    LogId([id.first, id.second])
}

struct PlacedSet {
    config: TLogSet,
    lines: Vec<Rc<Line>>,
    ids: Vec<LogId>,
    routers: Vec<LogId>,
    placement: RefCell<Placement>,
}

impl PlacedSet {
    fn new(config: TLogSet, lines: Vec<Rc<Line>>) -> Result<Self, Fault> {
        let teams = config.satellite_tag_locations.iter().map(|team| {
            let team = team.iter().map(|server| *server as usize);
            team.collect::<Vec<_>>()
        });
        let realm = Realm::new(config.locality, teams.collect());
        let policy = policy(&config.policy)
            .ok_or_else(|| Fault::violated("a set of log servers has a policy"))?;
        let localities: Vec<Attributes> = config.localities.iter().map(attributes).collect();
        Ok(Self {
            placement: RefCell::new(Placement::new(realm, policy, &localities)),
            ids: config.logs.iter().map(|log| log_id(log.id)).collect(),
            routers: config
                .log_routers
                .iter()
                .map(|log| log_id(log.id))
                .collect(),
            lines,
            config,
        })
    }

    fn is_local(&self) -> bool {
        self.config.is_local == Flag::On
    }

    fn described(&self) -> LogSet<'_> {
        LogSet {
            locality: self.config.locality,
            reach: match self.config.is_local {
                Flag::On => Reach::Local,
                Flag::Off => Reach::Remote,
            },
            start: self.config.start_version,
            format: LogFormat::WITH_PARTITIONED_TRANSACTION_STATE,
            placement: None,
            servers: &self.ids,
            routers: &self.routers,
            backups: &[],
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Order {
    pub previous: Version,
    pub version: Version,
    pub known_committed: Version,
    pub least_known_committed: Version,
    pub debug_id: Option<Uid>,
}

struct PoppedLog {
    network: NativeNetwork,
    id: LogId,
    log: Option<TLogInterface>,
}

impl Log for PoppedLog {
    fn id(&self) -> LogId {
        self.id
    }

    fn pop(&self, tag: Tag, goal: Goal) -> Option<Operation<()>> {
        let place = self.network.station().place(&self.log.as_ref()?.pop());
        let network = self.network.clone();
        let popping = async move {
            let asked = insist(network, place, |reply| TLogPopRequest {
                to: goal.up_to,
                durable_known_committed: goal.known_committed,
                tag,
                reply,
            });
            asked.await.map(drop)
        };
        Some(popping.boxed_local())
    }
}

pub struct LogSystem {
    voice: Voice,
    network: NativeNetwork,
    sets: Vec<PlacedSet>,
    router_tags: i32,
    state_tags: i32,
    has_pseudo_localities: bool,
    pops: Rc<Pops>,
    draining: Crew,
}

impl LogSystem {
    pub fn open(
        voice: &Voice,
        network: &NativeNetwork,
        histograms: &Histograms,
        config: &LogSystemConfig,
    ) -> Result<Self, Fault> {
        let line = |log: &KnownTLog| {
            let station = network.station();
            let place = log.interface.as_ref();
            let place = place.map(|log| station.place(&log.commit()));
            let address = place.map_or(UNKNOWN, |place| place.contact.primary);
            let group = format!("ToTlog_{}", log.id);
            let histogram = histograms.times(&group, &address.to_string());
            Line::to(voice, network, address, histogram)
        };
        let sets = config.log_sets.iter().map(|set| {
            let lines = match (set.is_local, set.logs.as_slice()) {
                (Flag::On, logs) => logs.iter().map(line).collect(),
                (Flag::Off, _) => Vec::new(),
            };
            PlacedSet::new(set.clone(), lines)
        });
        Ok(Self {
            voice: voice.clone(),
            network: network.clone(),
            sets: sets.collect::<Result<_, _>>()?,
            router_tags: config.log_router_tags,
            state_tags: config.transaction_state_tags,
            has_pseudo_localities: !config.pseudo_localities.is_empty(),
            pops: Rc::default(),
            draining: Crew::default(),
        })
    }

    fn local(&self) -> impl Iterator<Item = &PlacedSet> {
        self.sets
            .iter()
            .filter(|set| set.is_local() && !set.ids.is_empty())
    }

    fn drawn(&self, tags: i32) -> u16 {
        self.voice.between(0..i64::from(tags)) as u16
    }

    pub fn push(&self, order: Order, parcels: Vec<Bytes>) -> Pushed {
        let mut parcels = parcels.into_iter();
        let mut replies = Vec::new();
        let quorums = self.local().map(|set| {
            let logs = set.config.logs.iter().zip(&set.lines);
            let asked: Vec<Eventual<Version>> = logs
                .zip(&mut parcels)
                .map(|((log, line), messages)| {
                    let station = self.network.station();
                    let place = log.interface.as_ref();
                    let place = place.map(|log| station.place(&log.commit()));
                    let committed = commit(self.network.clone(), place, order, messages);
                    let shipment = Shipment {
                        line: line.clone(),
                        acknowledged: Eventual::launch(committed),
                    };
                    Eventual::launch(shipment.arrive())
                })
                .collect();
            replies.extend(asked.iter().cloned());
            let needed = asked.len() - set.config.write_anti_quorum as usize;
            Eventual::quorum(asked, needed)
        });
        let quorums: Vec<Eventual<()>> = quorums.collect();
        Pushed {
            durable: Eventual::all(quorums),
            replies,
        }
    }

    pub fn pop(&self, tag: Tag, up_to: Version, region: Locality) {
        let history = History {
            sets: self.sets.iter().map(PlacedSet::described).collect(),
            transaction_state_tags: self.state_tags as usize,
            old: Vec::new(),
            status: Status::Running,
            recover_at: None,
            recovered_at: None,
        };
        let goal = Goal {
            up_to,
            known_committed: Version(0),
        };
        let drains = self.pops.request(&history, tag, goal, region);
        drains.into_iter().for_each(|drain| self.drain(tag, drain));
    }

    pub fn pop_state(&self, up_to: Version, region: Locality) {
        (0..self.state_tags as u16).for_each(|id| {
            let locality = Locality::TRANSACTION_STATE;
            self.pop(Tag { locality, id }, up_to, region);
        });
    }

    fn drain(&self, tag: Tag, drain: Drain) {
        let config = &self.sets[drain.set].config;
        let known = match drain.kind {
            Kind::Server => &config.logs[drain.worker],
            Kind::Router => &config.log_routers[drain.worker],
        };
        let log = PoppedLog {
            network: self.network.clone(),
            id: log_id(known.id),
            log: known.interface.clone(),
        };
        let pops = self.pops.clone();
        let host: Voice = self.voice.clone();
        self.draining
            .add(pops.drain(host, log, tag, drain.kind, POP_DELAY));
    }

    pub fn host(&self) -> &Native {
        &self.voice.host
    }
}

async fn commit(
    network: NativeNetwork,
    place: Option<Place>,
    order: Order,
    messages: Bytes,
) -> Result<Version, Fault> {
    let place = place.ok_or_else(|| Fault::violated("a current log server is reachable"))?;
    let request = |reply| TLogCommitRequest {
        previous_version: order.previous,
        version: order.version,
        known_committed: order.known_committed,
        minimum_known_committed: order.least_known_committed,
        messages: messages.clone(),
        reply,
        debug_id: order.debug_id,
        log_count: 0,
        span: crustacean_native_database::message::NO_SPAN,
        sequencer_previous_version: order.previous,
        logs: Vec::new(),
    };
    let reply = insist(network, place, request).await?;
    Ok(reply.version)
}

#[derive(Clone)]
pub struct Pushed {
    pub replies: Vec<Eventual<Version>>,
    durable: Eventual<()>,
}

impl Pushed {
    pub async fn known_committed(self) -> Result<Version, Fault> {
        self.durable.await?;
        let replies = self.replies.iter().filter_map(Eventual::outcome);
        let versions = replies.flatten().copied();
        Ok(versions.fold(Version::LAST, Version::min))
    }
}

impl Logs for LogSystem {
    fn count(&self) -> usize {
        self.local().map(|set| set.ids.len()).sum()
    }

    fn router_tag(&self) -> Option<Tag> {
        let is_needed = self.router_tags > 0 || self.has_pseudo_localities;
        is_needed.then(|| Tag {
            locality: Locality::LOG_ROUTER,
            id: self.drawn(self.router_tags),
        })
    }

    fn state_tag(&self) -> Tag {
        Tag {
            locality: Locality::TRANSACTION_STATE,
            id: self.drawn(self.state_tags),
        }
    }

    fn places(&self, tags: &[Tag]) -> Vec<usize> {
        let mut first = 0;
        let mut draw = |count: usize| self.voice.between(0..count as i64) as usize;
        let places = self.local().flat_map(|set| {
            let mut placement = set.placement.borrow_mut();
            let servers = placement.servers_for(tags.iter().copied(), &mut draw);
            let offset = first;
            first = offset + set.ids.len();
            let placed: Vec<usize> = servers.iter().map(|server| offset + server).collect();
            placed
        });
        places.collect()
    }
}
