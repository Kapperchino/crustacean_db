use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use crustacean_core::{tag::Tag, version::Version};
use crustacean_log_system::{
    durability::{Durable, Inquest, Locked, Redundancy, Reply},
    history::Uid as LogId,
    rejoining::{Joiner, Reunion},
    roster::{Attributes, Roster},
};
use crustacean_native_network::{service::Caller, station::NativeNetwork};
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    trigger::{Trigger, Watched},
};
use crustacean_transport::{failure::Endurance, station::Availability};
use crustacean_wire::{
    domain::Flag,
    interface::{
        log::{TLogInterface, TLogLockResult, TLogPeekRequest},
        log_system::{KnownTLog, LogSystemConfig, TLogSet},
        worker::{FailureWatch, TLogRejoinReply},
    },
    reply::ReplyPromise,
    uid::Uid,
};
use futures::{
    FutureExt,
    future::{Either, pending, select},
};

use super::{switchboard::Inboxes, translation::filtered};
use crate::{
    epoch::{attributes, policy},
    insistence::{insist, insist_unless_failed, unless_gone},
    voice::Voice,
};

const AT_ONCE: Endurance = Endurance {
    seconds: 0.0,
    slope: 0.0,
};
const WATCH_INTERVAL: f64 = 1.0;
const NEVER_ENDED: Version = Version::LAST;

type Presence = Option<Rc<TLogInterface>>;

pub struct Berth {
    pub id: Uid,
    network: NativeNetwork,
    set: Rc<TLogSet>,
    log: Watched<Presence>,
}

pub struct Berths {
    logs: BTreeMap<Uid, Rc<Berth>>,
    pub joined: Trigger,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Current,
    Former { end: Version },
}

pub struct Lock {
    pub set: Rc<TLogSet>,
    pub standing: Standing,
    voice: Voice,
    berths: Vec<Rc<Berth>>,
    replies: Vec<Eventual<TLogLockResult>>,
    failures: Vec<Rc<Watched<Availability>>>,
    roster: Roster,
}

pub struct NativeReunion {
    voice: Voice,
    inboxes: Rc<Inboxes>,
    berths: Rc<Berths>,
    joiner: Rc<RefCell<Option<Arrival>>>,
    waiting: RefCell<BTreeMap<Uid, Caller<TLogRejoinReply>>>,
}

struct Arrival {
    log: TLogInterface,
    caller: Caller<TLogRejoinReply>,
}

fn log_id(id: Uid) -> LogId {
    LogId([id.first, id.second])
}

pub fn dismiss(caller: Caller<TLogRejoinReply>) {
    caller.answer(Ok(TLogRejoinReply {
        master_is_recovered: Flag::On,
    }));
}

impl Berth {
    fn log(&self) -> Presence {
        self.log.get()
    }

    async fn while_present<T>(
        &self,
        ask: impl Fn(Rc<TLogInterface>) -> Operation<T>,
    ) -> Result<T, Fault> {
        let mut answer = None;
        while answer.is_none() {
            let changed = self.log.next_change();
            let asked = self.log().map(&ask);
            let asked = asked.unwrap_or(pending().boxed_local());
            answer = match select(asked, changed).await {
                Either::Left((answer, _)) => Some(answer?),
                Either::Right((changed, _)) => {
                    changed?;
                    None
                }
            };
        }
        answer.ok_or(Fault::INTERNAL)
    }

    async fn locked(self: Rc<Self>, voice: Voice) -> Result<TLogLockResult, Fault> {
        let shown = self.id.abbreviated();
        voice.report(Event::info(c"TLogLockStarted").detail(c"TLog", shown.clone()));
        let locked = self.while_present(|log| {
            let network = self.network.clone();
            let place = network.station().place(&log.lock());
            let lock = |reply: ReplyPromise<TLogLockResult>| reply;
            async move { unless_gone(insist(network, place, lock).await).await }.boxed_local()
        });
        let locked = locked.await?;
        let told = Event::info(c"TLogLocked").detail(c"TLog", shown);
        voice.report(told.detail(c"End", locked.end.0));
        Ok(locked)
    }

    pub async fn popped(self: Rc<Self>, tag: Tag) -> Result<Version, Fault> {
        self.while_present(|log| {
            let network = self.network.clone();
            let place = network.station().place(&log.peek);
            async move {
                let request = |reply| TLogPeekRequest {
                    begin: Version(-1),
                    tag,
                    return_if_blocked: Flag::Off,
                    only_spilled: Flag::Off,
                    sequence: None,
                    reply,
                };
                let reply = unless_gone(insist(network, place, request).await).await?;
                let popped = reply.popped;
                popped.ok_or_else(|| Fault::violated("a peek from the start tells what is popped"))
            }
            .boxed_local()
        })
        .await
    }

    async fn track(self: Rc<Self>, state: Rc<Watched<Availability>>) -> Result<(), Fault> {
        let failures = self.network.failures().clone();
        loop {
            let changed = self.log.next_change();
            let watched = self.log().map(|log| {
                let network = self.network.clone();
                let place = network.station().place(&log.wait_failure());
                let (failures, state) = (failures.clone(), state.clone());
                async move {
                    loop {
                        let host = network.station();
                        let began = host.now();
                        state.set(failures.of_endpoint(place.endpoint()));
                        match state.get() {
                            Availability::Failed => {
                                let back = Availability::Available;
                                failures.clone().until(place.endpoint(), back).await?;
                            }
                            Availability::Available => {
                                let watch = |reply| FailureWatch { reply };
                                let network = network.clone();
                                let answer =
                                    insist_unless_failed(network, place, AT_ONCE, watch).await;
                                let rest = began + WATCH_INTERVAL - host.now();
                                let rest = answer.map_or(0.0, |_| rest.max(0.0));
                                host.pause(rest, Priority::DEFAULT_ENDPOINT).await?;
                            }
                        }
                    }
                }
                .boxed_local()
            });
            let watched: Operation<()> = watched.unwrap_or_else(|| {
                state.set(Availability::Failed);
                pending().boxed_local()
            });
            select(watched, changed).await.factor_first().0?;
        }
    }
}

impl Berths {
    pub fn of(network: &NativeNetwork, config: &LogSystemConfig) -> Rc<Self> {
        let old = config.old_logs.iter().flat_map(|old| &old.log_sets);
        let sets = config.log_sets.iter().chain(old);
        let berths = sets.flat_map(|set| {
            let set = Rc::new(set.clone());
            let ids: Vec<Uid> = set.logs.iter().map(|log| log.id).collect();
            ids.into_iter().map(move |id| Berth {
                id,
                network: network.clone(),
                set: set.clone(),
                log: Watched::new(None),
            })
        });
        let berths = berths.map(|berth| (berth.id, Rc::new(berth)));
        Rc::new(Self {
            logs: berths.collect(),
            joined: Trigger::default(),
        })
    }

    pub fn nobody() -> Rc<Self> {
        Rc::new(Self {
            logs: BTreeMap::new(),
            joined: Trigger::default(),
        })
    }

    pub fn manned(&self, set: &TLogSet) -> Vec<Rc<Berth>> {
        let logs = set.logs.iter();
        logs.filter_map(|log| self.logs.get(&log.id).cloned())
            .collect()
    }

    fn seated(&self, set: &TLogSet) -> TLogSet {
        let logs = set.logs.iter().map(|known| {
            let berth = self.logs.get(&known.id);
            let present = berth.and_then(|berth| berth.log());
            KnownTLog {
                id: known.id,
                interface: known
                    .interface
                    .clone()
                    .or_else(|| present.map(|log| TLogInterface::clone(&log))),
            }
        });
        TLogSet {
            logs: logs.collect(),
            ..set.clone()
        }
    }

    pub fn fill(&self, config: LogSystemConfig) -> LogSystemConfig {
        let mut config = config;
        let old = config.old_logs.iter_mut().flat_map(|old| &mut old.log_sets);
        let sets = config.log_sets.iter_mut().chain(old);
        sets.for_each(|set| *set = self.seated(set));
        config
    }
}

impl Lock {
    pub fn on(
        voice: &Voice,
        berths: &Berths,
        set: &TLogSet,
        standing: Standing,
    ) -> Result<Rc<Self>, Fault> {
        let policy = policy(&set.policy)
            .ok_or_else(|| Fault::violated("a set of log servers has a policy"))?;
        let localities: Vec<Attributes> = set.localities.iter().map(attributes).collect();
        let berths = berths.manned(set);
        let replies = berths.iter().map(|berth| {
            let locked = berth.clone().locked(voice.clone());
            Eventual::launch(locked)
        });
        Ok(Rc::new(Self {
            set: Rc::new(set.clone()),
            standing,
            voice: voice.clone(),
            replies: replies.collect(),
            failures: berths
                .iter()
                .map(|_| Rc::new(Watched::new(Availability::Available)))
                .collect(),
            roster: Roster::new(policy, &localities),
            berths,
        }))
    }

    pub fn watch(&self) -> Vec<Eventual<()>> {
        let watched = self.berths.iter().zip(&self.failures);
        let watched = watched.map(|(berth, state)| {
            let tracked = berth.clone().track(state.clone());
            Eventual::launch(tracked)
        });
        watched.collect()
    }

    pub fn end(&self) -> Version {
        match self.standing {
            Standing::Current => NEVER_ENDED,
            Standing::Former { end } => end,
        }
    }

    fn reply(&self, server: usize) -> Reply {
        let locked = self.replies[server].outcome();
        let locked = locked.and_then(|locked| locked.as_ref().ok());
        match (locked, self.failures[server].get()) {
            (Some(locked), Availability::Available) => Reply::Locked(Locked {
                end: locked.end,
                known_committed: locked.known_committed,
            }),
            _ => Reply::Silent,
        }
    }

    pub fn durable(&self, previous_end: Option<Version>) -> Option<Durable> {
        let replies: Vec<Reply> = (0..self.replies.len()).map(|log| self.reply(log)).collect();
        let inquest = Inquest {
            roster: &self.roster,
            redundancy: Redundancy::new(
                replies.len(),
                self.set.replication_factor as usize,
                self.set.write_anti_quorum as usize,
            ),
            replies: &replies,
            epoch_end: self.end(),
        };
        let mut draw = |count: usize| self.voice.between(0..count as i64) as usize;
        let conclusion = inquest.conclude(previous_end, &mut draw);
        let events = conclusion.events.into_iter();
        events.for_each(|event| self.voice.report(event));
        conclusion.durable
    }

    pub fn changes(&self) -> Vec<Operation<()>> {
        let logs = self.replies.iter().zip(&self.berths).zip(&self.failures);
        let changes = logs.flat_map(|((reply, berth), failure)| match reply.is_settled() {
            false => {
                let answered = reply.clone();
                vec![async move { answered.await.map_or(Ok(()), |_| Ok(())) }.boxed_local()]
            }
            true => vec![
                berth.log.next_change().boxed_local(),
                failure.next_change().boxed_local(),
            ],
        });
        changes.collect()
    }
}

impl NativeReunion {
    pub fn new(voice: &Voice, inboxes: &Rc<Inboxes>, berths: &Rc<Berths>) -> Self {
        Self {
            voice: voice.clone(),
            inboxes: inboxes.clone(),
            berths: berths.clone(),
            joiner: Rc::default(),
            waiting: RefCell::default(),
        }
    }
}

impl Reunion for NativeReunion {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn members(&self) -> Vec<LogId> {
        self.berths.logs.keys().copied().map(log_id).collect()
    }

    fn joiner(&self) -> Operation<Joiner> {
        let (inboxes, slot) = (self.inboxes.clone(), self.joiner.clone());
        let host = self.voice.host.clone();
        async move {
            let asked = inboxes.rejoins.next().await?;
            let log = asked.request.log;
            let joiner = Joiner {
                id: log_id(log.id),
                address: host.place(&log.commit()).contact.primary.to_string(),
            };
            slot.replace(Some(Arrival {
                log,
                caller: asked.caller,
            }));
            Ok(joiner)
        }
        .boxed_local()
    }

    fn welcome(&self, _place: usize) {
        let arrival = self.joiner.take().into_iter();
        arrival.for_each(|Arrival { log, caller }| {
            let berth = self.berths.logs.get(&log.id).into_iter();
            berth.for_each(|berth| {
                let known = berth.log().map(|known| known.commit());
                if known != Some(log.commit()) {
                    berth.log.renew(Some(Rc::new(TLogInterface {
                        locality: filtered(&berth.set.policy, &log.locality),
                        ..log.clone()
                    })));
                    self.berths.joined.fire();
                }
            });
            let earlier = self.waiting.borrow_mut().insert(log.id, caller);
            let earlier = earlier.into_iter();
            earlier.for_each(|earlier| {
                earlier.answer(Ok(TLogRejoinReply {
                    master_is_recovered: Flag::Off,
                }));
            });
        });
    }

    fn turn_away(&self) {
        let arrival = self.joiner.take().into_iter();
        arrival.for_each(|arrival| dismiss(arrival.caller));
    }
}

impl Drop for NativeReunion {
    fn drop(&mut self) {
        let waiting = self.waiting.take().into_values();
        waiting.for_each(dismiss);
    }
}
