use std::collections::BTreeMap;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::{Host, Operation},
};
use futures::{FutureExt, StreamExt, stream::FuturesUnordered};

use crate::{
    trace::{blame, unsigned},
    uid::Uid,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Chatter {
    Quiet,
    Logged,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Profiling {
    Off,
    On,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct RequestKnobs {
    pub parallel_replies: i64,
    pub straggler_seconds: i64,
    pub chatter: Chatter,
    pub profiling: Profiling,
}

pub trait Requests: 'static {
    type Answer: Clone + 'static;

    fn count(&self) -> usize;
    fn recipient(&self, index: usize) -> Uid;
    fn describe(&self, index: usize) -> String;
    fn send(&self, index: usize) -> Operation<Self::Answer>;
    fn renew(&self);
    fn unique_id(&self) -> Uid;
}

struct Reply<T> {
    outcome: Result<T, Fault>,
    ended: f64,
    _held: Operation<T>,
}

struct Returned<T> {
    index: usize,
    outcome: Result<T, Fault>,
    held: Operation<T>,
}

async fn returned<T: 'static>(index: usize, mut held: Operation<T>) -> Returned<T> {
    Returned {
        outcome: held.as_mut().await,
        index,
        held,
    }
}

pub struct Circular<'a, H, R> {
    pub host: &'a H,
    pub knobs: RequestKnobs,
    pub requests: R,
}

impl<H: Host, R: Requests> Circular<'_, H, R> {
    pub async fn deliver(&self) -> Result<(), Fault> {
        self.repeat(|_| Ok(())).await.map(|_| ())
    }

    pub async fn answers(&self) -> Result<Vec<R::Answer>, Fault> {
        let collect = |replies: &[Reply<R::Answer>]| {
            replies.iter().map(|reply| reply.outcome.clone()).collect()
        };
        self.repeat(collect).await.map(Option::unwrap_or_default)
    }

    async fn repeat<T>(
        &self,
        collect: impl Fn(&[Reply<R::Answer>]) -> Result<T, Fault>,
    ) -> Result<Option<T>, Fault> {
        let started = self.host.now();
        let mut outcome = self.attempt(started, &collect).await;
        while let Err(fault) = outcome {
            outcome = match fault.code {
                ErrorCode::OPERATION_CANCELLED => Ok(None),
                _ => {
                    self.lament(fault);
                    self.requests.renew();
                    self.attempt(started, &collect).await
                }
            };
        }
        outcome
    }

    async fn attempt<T>(
        &self,
        started: f64,
        collect: impl Fn(&[Reply<R::Answer>]) -> Result<T, Fault>,
    ) -> Result<Option<T>, Fault> {
        match self.requests.count() {
            0 => Ok(None),
            count => {
                let replies = self.gather(count).await?;
                if let Profiling::On = self.knobs.profiling {
                    self.profile(started, &replies);
                }
                collect(&replies).map(Some)
            }
        }
    }

    async fn gather(&self, count: usize) -> Result<Vec<Reply<R::Answer>>, Fault> {
        let mut replies: Vec<Option<Reply<R::Answer>>> = (0..count).map(|_| None).collect();
        let mut awaited: FuturesUnordered<_> = (0..count)
            .map(|index| returned(index, self.requests.send(index)))
            .collect();
        let mut outstanding = count;
        self.mention(outstanding, &replies);
        while outstanding > 0 {
            let round = self.round(&mut awaited, outstanding).await?;
            let ended = self.host.now();
            outstanding -= round.len();
            round.into_iter().for_each(|returned| {
                replies[returned.index] = Some(Reply {
                    outcome: returned.outcome,
                    ended,
                    _held: returned.held,
                });
            });
            self.mention(outstanding, &replies);
        }
        Ok(replies.into_iter().flatten().collect())
    }

    async fn round(
        &self,
        awaited: &mut FuturesUnordered<impl Future<Output = Returned<R::Answer>>>,
        outstanding: usize,
    ) -> Result<Vec<Returned<R::Answer>>, Fault> {
        let required = outstanding.min(self.knobs.parallel_replies as usize);
        let mut round: Vec<Returned<R::Answer>> = Vec::new();
        let mut answered = 0;
        while answered < required {
            let returned = awaited.next().await.ok_or_else(|| {
                Fault::violated("an outstanding reply is awaited until it arrives")
            })?;
            match returned.outcome {
                Ok(_) => answered += 1,
                Err(fault) if round.len() - answered == outstanding - required => Err(fault)?,
                Err(_) => {}
            }
            round.push(returned);
        }
        let mut ready = awaited.next().now_or_never().flatten();
        while let Some(returned) = ready {
            round.push(returned);
            ready = awaited.next().now_or_never().flatten();
        }
        Ok(round)
    }

    fn mention(&self, outstanding: usize, replies: &[Option<Reply<R::Answer>>]) {
        if let Chatter::Logged = self.knobs.chatter {
            replies.iter().enumerate().for_each(|(index, reply)| {
                let is_error = reply.as_ref().is_some_and(|reply| reply.outcome.is_err());
                self.host.report(
                    unsigned(Severity::Info, c"FastRestoreGetBatchReplies")
                        .repeated(Repetition::OncePerSecond)
                        .detail(c"Requests", replies.len())
                        .detail(c"OutstandingReplies", outstanding)
                        .detail(c"ReplyIndex", index)
                        .detail(c"ReplyIsReady", i64::from(reply.is_some()))
                        .detail(c"ReplyIsError", i64::from(is_error))
                        .detail(c"RequestNode", self.requests.recipient(index))
                        .detail(c"Request", self.requests.describe(index)),
                );
            });
        }
    }

    fn lament(&self, fault: Fault) {
        let event = || unsigned(Severity::Warning, c"FastRestoreSendBatchRequests");
        blame(self.host, event(), fault);
        let count = self.requests.count();
        (0..count).for_each(|index| {
            self.host.report(
                event()
                    .detail(c"SendBatchRequests", count)
                    .detail(c"RequestID", self.requests.recipient(index))
                    .detail(c"Request", self.requests.describe(index)),
            );
        });
    }

    fn profile(&self, started: f64, replies: &[Reply<R::Answer>]) {
        let batch = self.requests.unique_id();
        let event = |severity, kind| Event::new(severity, kind).about(batch.0);
        let mut ends = BTreeMap::<Uid, f64>::new();
        replies.iter().enumerate().for_each(|(index, reply)| {
            let recipient = self.requests.recipient(index);
            self.host.report(
                event(Severity::Info, c"ProfileSendRequestBatchLatency")
                    .detail(c"Node", recipient)
                    .detail(c"Request", self.requests.describe(index))
                    .detail(c"Duration", reply.ended - started),
            );
            let end = ends.entry(recipient).or_insert(reply.ended);
            *end = end.max(reply.ended);
        });
        let nothing = (Uid::default(), f64::MAX, Uid::default(), f64::MIN_POSITIVE);
        let (earliest_node, earliest, latest_node, latest) =
            ends.into_iter().fold(nothing, |found, (node, end)| {
                let (first, earliest, last, latest) = found;
                let (first, earliest) = match earliest > end {
                    true => (node, end),
                    false => (first, earliest),
                };
                match latest < end {
                    true => (first, earliest, node, end),
                    false => (first, earliest, last, latest),
                }
            });
        if latest - earliest > self.knobs.straggler_seconds as f64 {
            self.host.report(
                event(
                    Severity::Warning,
                    c"ProfileSendRequestBatchLatencyFoundStraggler",
                )
                .detail(c"SlowestNode", latest_node)
                .detail(c"FatestNode", earliest_node)
                .detail(c"EarliestEndtime", earliest)
                .detail(c"LagTime", latest - earliest),
            );
        }
    }
}
