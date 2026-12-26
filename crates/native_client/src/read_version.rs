use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    tasks::{awaited, checkpoint},
    witness::witnessed,
};
use futures::{FutureExt, TryFutureExt, future::pending};

use crate::{
    batching::{BatchPolicy, Contact, Filling, Freshness, Upkeep},
    race::first,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Standing {
    Stale,
    Current,
}

pub trait Consulting: Host {
    fn begin(&self);
    fn prepare(&self);
    fn proxies_changed(&self) -> Operation<()>;
    fn ask(&self) -> Operation<()>;
    fn accept(&self) -> Result<Standing, Fault>;
    fn complain(&self, fault: Fault);
}

#[derive(Clone, Copy)]
enum Heard {
    NewProxies,
    Reply,
}

async fn hear(consulting: &impl Consulting) -> Result<Standing, Fault> {
    consulting.prepare();
    let heard = first(
        consulting.proxies_changed().map_ok(|()| Heard::NewProxies),
        consulting.ask().map_ok(|()| Heard::Reply),
    )
    .await?;
    match heard {
        Heard::NewProxies => Ok(Standing::Stale),
        Heard::Reply => consulting.accept(),
    }
}

fn is_expected(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::BROKEN_PROMISE
            | ErrorCode::BATCH_TRANSACTION_THROTTLED
            | ErrorCode::GRV_PROXY_MEMORY_LIMIT_EXCEEDED
            | ErrorCode::PROXY_TAG_THROTTLED
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Complaints {
    Unexpected,
    All,
}

impl Complaints {
    fn include(self, code: ErrorCode) -> bool {
        self == Self::All || !is_expected(code)
    }
}

pub async fn consult(consulting: impl Consulting, complaints: Complaints) -> Result<(), Fault> {
    consulting.begin();
    let mut standing = Standing::Stale;
    while standing == Standing::Stale {
        standing = hear(&consulting).await.inspect_err(|fault| {
            if complaints.include(fault.code) {
                consulting.complain(*fault);
            }
        })?;
    }
    Ok(())
}

pub trait Gathering: Host {
    fn hear(&self) -> Operation<()>;
    fn latency(&self) -> Operation<f64>;
    fn collected(&self) -> Operation<()>;
    fn take(&self) -> usize;
    fn count_full(&self);
    fn count_expired(&self);
    fn sample(&self, latency: f64);
    fn dispatch(&self);
}

enum Event {
    Request,
    Expired,
    Latency(f64),
    Collected,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Next {
    Gather,
    Dispatch,
}

struct Batch {
    policy: BatchPolicy,
    pause: f64,
    limit: Option<Operation<()>>,
}

impl Batch {
    async fn expired(&mut self) -> Result<Event, Fault> {
        match &mut self.limit {
            Some(limit) => limit.await.map(|()| Event::Expired),
            None => pending().await,
        }
    }

    async fn next(&mut self, gathering: &impl Gathering) -> Result<Event, Fault> {
        let requested = gathering.hear().map_ok(|()| Event::Request);
        let measured = gathering.latency().map_ok(Event::Latency);
        let collected = gathering.collected().map_ok(|()| Event::Collected);
        first(
            requested,
            first(self.expired(), first(measured, collected)).boxed_local(),
        )
        .await
    }

    fn take(&mut self, gathering: &impl Gathering) -> Next {
        match (self.policy.filling(gathering.take()), self.limit.is_some()) {
            (Filling::Full, _) => {
                gathering.count_full();
                Next::Dispatch
            }
            (Filling::Open, true) => Next::Gather,
            (Filling::Open, false) => {
                self.limit =
                    Some(gathering.pause(self.pause, Priority::GET_CONSISTENT_READ_VERSION));
                Next::Gather
            }
        }
    }

    fn react(&mut self, gathering: &impl Gathering, event: Event) -> Next {
        match event {
            Event::Request => self.take(gathering),
            Event::Expired => {
                gathering.count_expired();
                Next::Dispatch
            }
            Event::Latency(latency) => {
                self.pause = self.policy.wait_after(self.pause, latency);
                gathering.sample(latency);
                Next::Gather
            }
            Event::Collected => Next::Gather,
        }
    }
}

pub async fn gather(gathering: impl Gathering, policy: BatchPolicy) -> Result<(), Fault> {
    let mut batch = Batch {
        policy,
        pause: 0.0,
        limit: None,
    };
    loop {
        let event = batch.next(&gathering).await?;
        if batch.react(&gathering, event) == Next::Dispatch {
            gathering.dispatch();
            batch.limit = None;
            checkpoint().await;
        }
    }
}

pub trait Arrival: Host {
    fn reply(&self) -> Operation<()>;
    fn note(&self);
    fn is_locked_out(&self) -> bool;
    fn count_completed(&self) -> Result<(), Fault>;
    fn is_throttled(&self) -> bool;
    fn count_throttled(&self);
    fn publish(&self);
}

pub async fn arrive(arrival: impl Arrival) -> Result<(), Fault> {
    arrival.reply().await?;
    arrival.note();
    match arrival.is_locked_out() {
        true => Err(Fault::genuine(ErrorCode::DATABASE_LOCKED)),
        false => arrival.count_completed(),
    }?;
    match arrival.is_throttled() {
        true => {
            arrival.count_throttled();
            Err(Fault::genuine(ErrorCode::TAG_THROTTLED))
        }
        false => {
            arrival.publish();
            Ok(())
        }
    }
}

pub trait Renewing: Host {
    fn is_off(&self) -> bool;
    fn refresh(&self) -> Operation<()>;
    fn confirmed(&self) -> f64;
    fn contacted(&self) -> f64;
    fn describe(&self, contact: Contact, now: f64);
    fn read_version(&self) -> Operation<()>;
    fn renewed(&self, asked: f64, delay: f64);
    fn lament(&self, fault: Fault);
    fn recover(&self, fault: Fault) -> Operation<()>;
    fn back_off(&self) -> Operation<()>;
    fn fail(&self, fault: Fault);
}

const FIRST_DELAY: f64 = 0.001;

async fn keep_renewing(renewing: &impl Renewing, freshness: Freshness) -> Result<(), Fault> {
    let mut delay = FIRST_DELAY;
    while !renewing.is_off() {
        awaited(renewing.refresh()).await?;
        let asked = renewing.now();
        let contact = Contact {
            confirmed: renewing.confirmed(),
            contacted: renewing.contacted(),
            delay,
        };
        renewing.describe(contact, asked);
        match freshness.upkeep(&contact, asked) {
            Upkeep::Rest(rest) => renewing.pause(rest, Priority::DEFAULT_DELAY).await?,
            Upkeep::Renew => {
                let renewed = witnessed(
                    |fault| renewing.lament(fault),
                    awaited(renewing.read_version()),
                );
                match renewed.await {
                    Ok(()) => {
                        delay = (delay + (renewing.now() - asked)) / 2.0;
                        renewing.renewed(asked, delay);
                    }
                    Err(fault) => {
                        awaited(renewing.recover(fault)).await?;
                        renewing.back_off().await?;
                    }
                }
            }
        }
    }
    Ok(())
}

pub async fn renew(renewing: impl Renewing, freshness: Freshness) -> Result<(), Fault> {
    witnessed(
        |fault| renewing.fail(fault),
        keep_renewing(&renewing, freshness),
    )
    .await
}
