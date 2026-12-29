use std::collections::VecDeque;

use crustacean_core::version::Version;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::future::{Either, TryJoinAll, poll_immediate, select, try_join_all};

use crate::proxy::{Proxy, Recovery};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Passage {
    committed: Version,
    popped: Version,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Relay {
    #[default]
    Unneeded,
    Needed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recorded {
    Nothing,
    Kept,
    OldestDiscarded,
}

#[derive(Debug, Default)]
pub struct PopHistory {
    relay: Relay,
    passages: VecDeque<Passage>,
    last: Version,
}

impl PopHistory {
    pub fn last(&self) -> Version {
        self.last
    }

    pub fn start(&mut self) {
        self.relay = Relay::Needed;
    }

    pub fn record(&mut self, committed: Version, popped: Version, capacity: usize) -> Recorded {
        let latest = self
            .passages
            .back()
            .map_or(self.last, |passage| passage.popped);
        match self.relay {
            Relay::Needed if popped > latest => {
                let discarded = Some(())
                    .filter(|()| self.passages.len() >= capacity)
                    .and_then(|()| self.passages.pop_front());
                self.passages.push_back(Passage { committed, popped });
                discarded.map_or(Recorded::Kept, |_| Recorded::OldestDiscarded)
            }
            Relay::Needed | Relay::Unneeded => Recorded::Nothing,
        }
    }

    pub fn release(&mut self, everywhere: Version) -> Vec<Version> {
        let released = self
            .passages
            .iter()
            .take_while(|passage| passage.committed <= everywhere)
            .count();
        let popped: Vec<_> = self
            .passages
            .drain(..released)
            .map(|passage| passage.popped)
            .collect();
        self.last = popped.last().copied().unwrap_or(self.last);
        popped
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recruitment {
    Complete,
    Partial,
}

pub trait RemoteLogs: 'static {
    fn recruitment(&self) -> Recruitment;
    fn versions(&self) -> Vec<Operation<Version>>;
}

pub trait RemoteDesk: Proxy {
    type Logs: RemoteLogs;

    fn remote_logs(&self) -> Option<Self::Logs>;
    fn pop_remotely(&self, through: Version);
}

type Replies = TryJoinAll<Operation<Version>>;

async fn keep_popping<P: RemoteDesk>(
    proxy: &P,
    logs: P::Logs,
    replies: &mut Replies,
) -> Result<(), Fault> {
    let mut turn = Turn::Ask;
    while turn != Turn::Leave {
        turn = match turn {
            Turn::Ask => {
                *replies = try_join_all([]);
                *replies = try_join_all(logs.versions().into_iter().rev());
                let mut changed = proxy.changed();
                match select(&mut *replies, &mut changed).await {
                    Either::Right((change, _)) => change.map(|()| Turn::Leave)?,
                    Either::Left((versions, _)) => {
                        let reached = versions?.into_iter().fold(Version::LAST, Version::min);
                        match poll_immediate(&mut changed).await {
                            Some(change) => change.map(|()| Turn::Leave)?,
                            None => Turn::Pop(reached),
                        }
                    }
                }
            }
            Turn::Pop(reached) => {
                let released = proxy.books().pops.borrow_mut().release(reached);
                released
                    .into_iter()
                    .for_each(|version| proxy.pop_remotely(version));
                Turn::Rest
            }
            Turn::Rest => {
                let interval = proxy.tuning().remote_log_interval;
                let rested = proxy.host().pause(interval, Priority::DEFAULT_DELAY);
                match select(rested, proxy.changed()).await {
                    Either::Left((rested, _)) => rested.map(|()| Turn::Ask)?,
                    Either::Right((change, _)) => change.map(|()| Turn::Leave)?,
                }
            }
            Turn::Leave => Turn::Leave,
        };
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Turn {
    Ask,
    Pop(Version),
    Rest,
    Leave,
}

pub async fn follow_remote_logs<P: RemoteDesk>(proxy: P) -> Result<(), Fault> {
    let mut replies = try_join_all([]);
    loop {
        proxy.host().pause(0.0, Priority::DEFAULT_DELAY).await?;
        let logs = Some(())
            .filter(|()| proxy.recovery() >= Recovery::ALL_LOGS_RECRUITED)
            .and_then(|()| proxy.remote_logs())
            .filter(|logs| logs.recruitment() == Recruitment::Complete);
        match logs {
            None => proxy.changed().await?,
            Some(logs) => {
                proxy.books().pops.borrow_mut().start();
                keep_popping(&proxy, logs, &mut replies).await?;
            }
        }
    }
}
