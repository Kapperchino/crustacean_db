use std::convert::Infallible;

use crustacean_core::version::Version;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::TryFutureExt;

use crate::choice::choose;

const SLOW_LOOP: f64 = 0.050;
const SLOW_LOOP_REPORTS: f64 = 0.01;
const SHORTEST_CHECK: f64 = 0.1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Event {
    TrafficDue,
    ServersChanged,
    ShardStateAsked,
    QueueAsked,
    EngineAsked,
    Updated,
    CheckpointAsked,
    CheckpointFetched,
    CostReported,
    CheckpointRowsFetched,
    AuditAsked,
    StatisticsDue,
    HotShardsAsked,
    CheckSumAsked,
    MemberFinished,
}

const EVENTS: [Event; 15] = [
    Event::TrafficDue,
    Event::ServersChanged,
    Event::ShardStateAsked,
    Event::QueueAsked,
    Event::EngineAsked,
    Event::Updated,
    Event::CheckpointAsked,
    Event::CheckpointFetched,
    Event::CostReported,
    Event::CheckpointRowsFetched,
    Event::AuditAsked,
    Event::StatisticsDue,
    Event::HotShardsAsked,
    Event::CheckSumAsked,
    Event::MemberFinished,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recovery {
    Underway,
    AcceptingCommits,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Logs {
    Missing,
    Known,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pull {
    Waiting,
    Received,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShardQuestion {
    Now,
    WhenReady,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reporter {
    Known,
    New,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct CostReport {
    pub reporter: Reporter,
    pub posted: f64,
    pub latest: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Audit {
    Invalid,
    Replicas,
    Shard,
    Unknown,
}

pub trait Core {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn open(&self);
    fn count_loop(&self);
    fn report_slow_loop(&self, elapsed: f64);
    fn occurred(&self, event: Event) -> Operation<()>;
    fn quiet_period(&self) -> f64;
    fn last_update(&self) -> f64;
    fn become_quiet(&self);
    fn check_traffic_after(&self, seconds: f64);
    fn follow_servers(&self);
    fn recovery(&self) -> Recovery;
    fn connect_logs(&self) -> Result<Logs, Fault>;
    fn read_logs(&self) -> Result<(), Fault>;
    fn pull(&self) -> Pull;
    fn restart_updates(&self);
    fn follow_latency_bands(&self);
    fn shard_question(&self) -> ShardQuestion;
    fn answer_shard_state(&self);
    fn await_shard(&self);
    fn answer_queue(&self) -> Result<(), Fault>;
    fn answer_engine(&self);
    fn finish_pull(&self);
    fn logs(&self) -> Logs;
    fn update(&self);
    fn stop_updates(&self);
    fn make_checkpoint(&self);
    fn send_checkpoint(&self);
    fn cost_report(&self) -> CostReport;
    fn follow_reporter(&self);
    fn accept_costs(&self);
    fn send_checkpoint_rows(&self);
    fn audit(&self) -> Audit;
    fn refuse_audit(&self);
    fn audit_replicas(&self);
    fn audit_shard(&self);
    fn refuse_unknown_audit(&self);
    fn publish_statistics(&self);
    fn refuse_hot_shards(&self);
    fn refuse_check_sum(&self);
    fn forget(&self, event: Event);
}

fn check_traffic(core: &impl Core) {
    let period = core.quiet_period();
    let silence = core.host().now() - core.last_update();
    match silence >= period {
        true => {
            core.become_quiet();
            core.check_traffic_after(period);
        }
        false => core.check_traffic_after((period - silence).max(SHORTEST_CHECK)),
    }
}

fn adopt_logs(core: &impl Core) -> Result<(), Fault> {
    match core.connect_logs()? {
        Logs::Missing => {}
        Logs::Known => core.read_logs()?,
    }
    match core.pull() {
        Pull::Received => {}
        Pull::Waiting => core.restart_updates(),
    }
    Ok(())
}

fn follow_servers(core: &impl Core) -> Result<(), Fault> {
    core.follow_servers();
    match core.recovery() {
        Recovery::Underway => {}
        Recovery::AcceptingCommits => adopt_logs(core)?,
    }
    core.follow_latency_bands();
    Ok(())
}

fn update(core: &impl Core) {
    core.finish_pull();
    match core.logs() {
        Logs::Missing => core.stop_updates(),
        Logs::Known => core.update(),
    }
}

fn record_costs(core: &impl Core) -> Result<(), Fault> {
    let report = core.cost_report();
    let latest = match report.reporter {
        Reporter::Known => report.latest,
        Reporter::New => {
            core.follow_reporter();
            -1.0
        }
    };
    match report.posted {
        posted if posted <= 0.0 => Err(Fault::violated("a cost report has a time")),
        posted if posted < latest => Ok(()),
        _ => {
            core.accept_costs();
            Ok(())
        }
    }
}

fn start_audit(core: &impl Core) {
    match core.audit() {
        Audit::Invalid => core.refuse_audit(),
        Audit::Replicas => core.audit_replicas(),
        Audit::Shard => core.audit_shard(),
        Audit::Unknown => core.refuse_unknown_audit(),
    }
}

fn answer_shard_state(core: &impl Core) {
    match core.shard_question() {
        ShardQuestion::Now => core.answer_shard_state(),
        ShardQuestion::WhenReady => core.await_shard(),
    }
}

fn handle(core: &impl Core, event: Event) -> Result<(), Fault> {
    match event {
        Event::TrafficDue => check_traffic(core),
        Event::ServersChanged => follow_servers(core)?,
        Event::ShardStateAsked => answer_shard_state(core),
        Event::QueueAsked => core.answer_queue()?,
        Event::EngineAsked => core.answer_engine(),
        Event::Updated => update(core),
        Event::CheckpointAsked => core.make_checkpoint(),
        Event::CheckpointFetched => core.send_checkpoint(),
        Event::CostReported => record_costs(core)?,
        Event::CheckpointRowsFetched => core.send_checkpoint_rows(),
        Event::AuditAsked => start_audit(core),
        Event::StatisticsDue => core.publish_statistics(),
        Event::HotShardsAsked => core.refuse_hot_shards(),
        Event::CheckSumAsked => core.refuse_check_sum(),
        Event::MemberFinished => {}
    }
    Ok(())
}

pub async fn run_core(core: impl Core) -> Result<Infallible, Fault> {
    let host = core.host();
    let mut last_top = host.now();
    core.open();
    loop {
        core.count_loop();
        let top = host.now();
        let elapsed = top - last_top;
        if elapsed > SLOW_LOOP && host.uniform() < SLOW_LOOP_REPORTS {
            core.report_slow_loop(elapsed);
        }
        last_top = top;
        let occurrences = EVENTS.iter().map(|event| -> Operation<Event> {
            Box::pin(core.occurred(*event).map_ok(|()| *event))
        });
        let event = choose(occurrences).await?;
        handle(&core, event)?;
        core.forget(event);
    }
}

pub trait Counter {
    fn asked(&self) -> Operation<()>;
    fn admit(&self);
}

pub async fn attend(counter: impl Counter) -> Result<Infallible, Fault> {
    loop {
        counter.asked().await?;
        counter.admit();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lag {
    Small,
    Large,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct LagTuning {
    pub interval: f64,
    pub versions: i64,
    pub checks: i32,
}

pub trait Pacer {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn tuning(&self) -> LagTuning;
    fn open_read(&self);
    fn newest_committed(&self) -> Operation<Version>;
    fn recover(&self, fault: Fault) -> Operation<()>;
    fn version(&self) -> Version;
    fn set_lag(&self, lag: Lag);
}

async fn newest_committed(pacer: &impl Pacer) -> Result<Version, Fault> {
    let mut newest = None;
    while newest.is_none() {
        match pacer.newest_committed().await {
            Ok(version) => newest = Some(version),
            Err(fault) => pacer.recover(fault).await?,
        }
    }
    newest.ok_or_else(|| Fault::violated("a version was read"))
}

pub async fn check_lag(pacer: impl Pacer) -> Result<Infallible, Fault> {
    let mut behind = 0i32;
    loop {
        pacer
            .host()
            .pause(pacer.tuning().interval, Priority::DEFAULT_DELAY)
            .await?;
        pacer.open_read();
        let newest = newest_committed(&pacer).await?;
        let tuning = pacer.tuning();
        behind = match newest.0 > pacer.version().0 + tuning.versions {
            true => behind.saturating_add(1),
            false => 0,
        };
        pacer.set_lag(match behind >= tuning.checks {
            true => Lag::Large,
            false => Lag::Small,
        });
    }
}
