use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::successor};
use crustacean_runtime::{
    coded,
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    last_first::LastFirst,
    tasks::awaited,
    witness::witnessed,
};
use futures::future::{Either, select};

use crate::{
    chart::{Direction, END},
    journey::Shard,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Portion {
    pub rows: i32,
    pub last: Bytes,
    pub more: bool,
}

coded!(Portion { rows, last, more });

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Parcel {
    pub from_start: bool,
    pub to_end: bool,
    pub through: Option<Bytes>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Turn {
    Stay,
    NextShard,
    Relocate,
    Finish,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arrival {
    Reply,
    End,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Condition {
    Healthy,
    Failed,
}

pub trait Fragment: Host {
    fn locate(&self, keys: &Shard) -> Operation<Vec<Shard>>;
    fn prepare(&self, shard: usize, keys: &Shard) -> Result<(), Fault>;
    fn begin(&self);
    fn replicas(&self) -> Vec<Condition>;
    fn await_replica(&self) -> Operation<()>;
    fn replaced(&self) -> Operation<()>;
    fn open(&self, replica: usize);
    fn drained(&self) -> Operation<()>;
    fn next(&self) -> Operation<()>;
    fn count_reply(&self);
    fn accept(&self, arrival: Arrival) -> Portion;
    fn send(&self, parcel: &Parcel);
    fn finish(&self);
    fn fail(&self, fault: Fault);
    fn tell_twin(&self, fault: Fault);
    fn forget(&self, keys: &Shard);
    fn wait_out(&self) -> Operation<()>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Route {
    keys: Shard,
    direction: Direction,
    shards: Vec<Shard>,
    current: usize,
}

impl Route {
    pub fn new(keys: Shard, direction: Direction) -> Self {
        Self {
            keys,
            direction,
            shards: Vec::new(),
            current: 0,
        }
    }

    pub fn keys(&self) -> &Shard {
        &self.keys
    }

    pub fn enter(&mut self, shards: Vec<Shard>) -> Result<(), Fault> {
        self.current = 0;
        self.shards = shards;
        (!self.shards.is_empty())
            .then_some(())
            .ok_or_else(|| Fault::violated("a range is located on a shard"))
    }

    pub fn shard(&self) -> &Shard {
        &self.shards[self.current]
    }

    fn narrow(&mut self, last: &Bytes) {
        let shard = &mut self.shards[self.current];
        match self.direction {
            Direction::Forward => shard.begin = successor(last),
            Direction::Backward => shard.end = last.clone(),
        }
    }

    fn beyond(&self) -> Shard {
        let Shard { begin, end } = self.shard().clone();
        match self.direction {
            Direction::Forward => Shard {
                begin: end,
                end: self.keys.end.clone(),
            },
            Direction::Backward => Shard {
                begin: self.keys.begin.clone(),
                end: begin,
            },
        }
    }

    fn boundary(&self, keys: &Shard) -> Bytes {
        match self.direction {
            Direction::Forward => keys.end.clone(),
            Direction::Backward => keys.begin.clone(),
        }
    }

    pub fn digest(&mut self, portion: &Portion) -> Result<(Parcel, Turn), Fault> {
        let ends_shard = self.direction == Direction::Backward
            && portion.rows > 0
            && portion.last == self.shard().begin;
        match (portion.more && !ends_shard, portion.rows) {
            (true, 0) => Err(Fault::violated("a reply that has more has a row")),
            (true, _) => {
                self.narrow(&portion.last);
                let Shard { begin, end } = self.shard();
                match begin >= end {
                    true => Ok(self.leave_shard()),
                    false => Ok((self.midway(), Turn::Stay)),
                }
            }
            (false, _) => Ok(self.leave_shard()),
        }
    }

    fn midway(&self) -> Parcel {
        Parcel {
            from_start: self.keys.begin.is_empty() && self.direction == Direction::Forward,
            to_end: self.keys.end == END && self.direction == Direction::Backward,
            through: None,
        }
    }

    fn leave_shard(&mut self) -> (Parcel, Turn) {
        let is_last = self.current + 1 == self.shards.len();
        let left = self.beyond();
        let at_boundary = Parcel {
            from_start: false,
            to_end: false,
            through: Some(self.boundary(self.shard())),
        };
        match (is_last, left.begin >= left.end) {
            (true, true) => {
                let Shard { begin, end } = self.shard();
                let parcel = Parcel {
                    from_start: begin.is_empty(),
                    to_end: *end == END,
                    through: Some(self.boundary(&self.keys)),
                };
                (parcel, Turn::Finish)
            }
            (true, false) => {
                self.keys = left;
                (at_boundary, Turn::Relocate)
            }
            (false, _) => {
                self.current += 1;
                (at_boundary, Turn::NextShard)
            }
        }
    }

    pub fn repair(&mut self) {
        let Shard { begin, end } = self.shard().clone();
        match self.direction {
            Direction::Forward => self.keys.begin = begin,
            Direction::Backward => self.keys.end = end,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Locate,
    Read,
    Done,
}

pub async fn stream_fragment(
    fragment: impl Fragment,
    keys: Shard,
    direction: Direction,
) -> Result<(), Fault> {
    let mut route = Route::new(keys, direction);
    let mut stage = Stage::Locate;
    while stage != Stage::Done {
        stage = match stage {
            Stage::Locate => {
                route.enter(awaited(fragment.locate(route.keys())).await?)?;
                Stage::Read
            }
            Stage::Read => {
                fragment.prepare(route.current, route.shard())?;
                let read = read_shard(&fragment, &mut route);
                match witnessed(|fault| fragment.tell_twin(fault), read).await {
                    Ok(stage) => stage,
                    Err(fault) => recover(&fragment, &mut route, fault).await?,
                }
            }
            Stage::Done => Stage::Done,
        };
    }
    Ok(())
}

async fn recover(
    fragment: &impl Fragment,
    route: &mut Route,
    fault: Fault,
) -> Result<Stage, Fault> {
    match fault.code {
        ErrorCode::OPERATION_CANCELLED => Err(fault),
        ErrorCode::WRONG_SHARD_SERVER
        | ErrorCode::ALL_ALTERNATIVES_FAILED
        | ErrorCode::CONNECTION_FAILED
        | ErrorCode::REQUEST_MAYBE_DELIVERED => {
            route.repair();
            fragment.forget(route.keys());
            fragment.wait_out().await?;
            Ok(Stage::Locate)
        }
        _ => {
            fragment.fail(fault);
            Ok(Stage::Done)
        }
    }
}

const OUTDATED: Fault = Fault::genuine(ErrorCode::TRANSACTION_TOO_OLD);
const ENDED: Fault = Fault::genuine(ErrorCode::END_OF_STREAM);

async fn read_shard(fragment: &impl Fragment, route: &mut Route) -> Result<Stage, Fault> {
    fragment.begin();
    match fragment.replicas().is_empty() {
        true => {
            fragment.replaced().await?;
            fragment.fail(OUTDATED);
            Ok(Stage::Done)
        }
        false => {
            fragment.open(choose_replica(fragment).await?);
            read_replies(fragment, route).await
        }
    }
}

async fn choose_replica(fragment: &impl Fragment) -> Result<usize, Fault> {
    let mut chosen = pick(fragment, fragment.replicas());
    while chosen.is_none() {
        fragment.await_replica().await?;
        chosen = pick(fragment, fragment.replicas());
    }
    chosen.ok_or(Fault::INTERNAL)
}

pub fn pick(host: &impl Host, replicas: Vec<Condition>) -> Option<usize> {
    replicas
        .into_iter()
        .enumerate()
        .filter(|(_, condition)| *condition == Condition::Healthy)
        .zip(1..)
        .fold(None, |chosen, ((replica, _), rivals)| {
            match host.uniform() <= 1.0 / f64::from(rivals) {
                true => Some(replica),
                false => chosen,
            }
        })
}

enum Heard {
    Arrival(Arrival),
    Replaced,
}

async fn hear(fragment: &impl Fragment) -> Result<Heard, Fault> {
    let replaced = fragment.replaced();
    let outcome = match select(replaced, fragment.next()).await {
        Either::Left((replaced, _)) => replaced.map(|()| Heard::Replaced),
        Either::Right((reply, _)) => {
            fragment.count_reply();
            reply.map(|()| Heard::Arrival(Arrival::Reply))
        }
    };
    match outcome {
        Err(fault) if fault.code == ErrorCode::END_OF_STREAM => Ok(Heard::Arrival(Arrival::End)),
        Err(fault) if fault.code == ErrorCode::BROKEN_PROMISE => {
            Err(Fault::genuine(ErrorCode::CONNECTION_FAILED))
        }
        heard => heard,
    }
}

async fn read_replies(fragment: &impl Fragment, route: &mut Route) -> Result<Stage, Fault> {
    let mut turn = Turn::Stay;
    let mut replaced = false;
    while turn == Turn::Stay && !replaced {
        awaited(fragment.drained()).await?;
        match hear(fragment).await? {
            Heard::Replaced => replaced = true,
            Heard::Arrival(arrival) => {
                let portion = fragment.accept(arrival);
                let (parcel, next) = digest(fragment, route, &portion)?;
                fragment.send(&parcel);
                turn = next;
            }
        }
    }
    Ok(match (replaced, turn) {
        (true, _) => {
            fragment.fail(OUTDATED);
            fragment.tell_twin(OUTDATED);
            Stage::Done
        }
        (false, Turn::Finish) => {
            fragment.finish();
            fragment.tell_twin(ENDED);
            Stage::Done
        }
        (false, Turn::Relocate) => Stage::Locate,
        (false, Turn::NextShard | Turn::Stay) => Stage::Read,
    })
}

fn digest(
    fragment: &impl Fragment,
    route: &mut Route,
    portion: &Portion,
) -> Result<(Parcel, Turn), Fault> {
    route.digest(portion).inspect_err(|_| {
        let reason = "More data indicated but no rows present";
        let event = Event::error(c"GetRangeStreamError").unnamed();
        fragment.report(event.detail(c"Reason", reason));
    })
}

pub trait RangeStream: Host {
    type Fragment: Fragment;

    fn start(&self) -> Operation<()>;
    fn resolve_begin(&self) -> Operation<Bytes>;
    fn resolve_end(&self) -> Operation<Bytes>;
    fn claim(&self, begin: &Bytes, end: &Bytes);
    fn locate(&self, key: &Bytes) -> Operation<Shard>;
    fn split(&self, keys: &Shard) -> Operation<Vec<Bytes>>;
    fn fragment(&self) -> Operation<Self::Fragment>;
    fn finish(&self) -> Operation<()>;
}

pub async fn stream_range<S: RangeStream>(stream: S, direction: Direction) -> Result<(), Fault> {
    stream.start().await?;
    let [begin, end] = [stream.resolve_begin(), stream.resolve_end()];
    let mut left = Shard {
        begin: begin.await?,
        end: end.await?,
    };
    stream.claim(&left.begin, &left.end);
    match left.begin >= left.end {
        true => stream.finish().await,
        false => {
            let mut fragments = LastFirst::default();
            while left.begin < left.end {
                let sought = match direction {
                    Direction::Forward => &left.begin,
                    Direction::Backward => &left.end,
                };
                let shard = intersection(&awaited(stream.locate(sought)).await?, &left);
                let points = awaited(stream.split(&shard)).await?;
                for keys in pieces(&shard, points, direction) {
                    let fragment = awaited(stream.fragment()).await?;
                    let work = stream_fragment(fragment, keys, direction);
                    fragments.push(Eventual::launch(work));
                }
                match direction {
                    Direction::Forward => left.begin = shard.end,
                    Direction::Backward => left.end = shard.begin,
                }
            }
            let delivered = Eventual::all(fragments.to_vec());
            delivered.and(Eventual::launch(stream.finish())).await
        }
    }
}

fn intersection(shard: &Shard, keys: &Shard) -> Shard {
    Shard {
        begin: shard.begin.clone().max(keys.begin.clone()),
        end: shard.end.clone().min(keys.end.clone()),
    }
}

pub fn pieces(shard: &Shard, points: Vec<Bytes>, direction: Direction) -> Vec<Shard> {
    let ends = points.iter().cloned().chain([shard.end.clone()]);
    let begins = [shard.begin.clone()].into_iter().chain(points.clone());
    let mut pieces: Vec<_> = begins
        .zip(ends)
        .map(|(begin, end)| Shard { begin, end })
        .filter(|Shard { begin, end }| begin < end)
        .collect();
    match direction {
        Direction::Forward => pieces,
        Direction::Backward => {
            pieces.reverse();
            pieces
        }
    }
}
