use std::{ops::ControlFlow, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    calls::next_call,
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Odds, Operation, Site},
    priority::Priority,
    term::{Farewell, serve_alone},
};
use futures::future::pending;

const LINGERING: Site = Site {
    component: "worker",
    number: 313,
};
const LINGERING_TIME: f64 = 1.0;

pub trait Desk: 'static {
    fn listen(&self, call: usize) -> Operation<()>;
    fn answer(&self, call: usize) -> Result<ControlFlow<()>, Fault>;
}

pub async fn serve_desk(desk: impl Desk, calls: usize) -> Result<(), Fault> {
    let calls: Vec<usize> = (0..calls).collect();
    let mut serving = ControlFlow::Continue(());
    while serving.is_continue() {
        let (call, arrived) = next_call(&calls, |call| desk.listen(call)).await;
        arrived?;
        serving = desk.answer(call)?;
    }
    Ok(())
}

pub async fn linger(host: impl Host, work: Operation<()>) -> Result<(), Fault> {
    work.await?;
    match host.misbehaves(LINGERING, Odds::Usual) {
        true => host.pause(LINGERING_TIME, Priority::DEFAULT_DELAY).await,
        false => Ok(()),
    }
}

pub async fn tolerate_missing_files(
    host: impl Host,
    coordinator: Operation<()>,
) -> Result<(), Fault> {
    match coordinator.await {
        Err(fault) if fault.code == ErrorCode::FILE_NOT_FOUND => {
            host.report(
                Event::new(Severity::Warning, c"ClusterCoordinatorFailed")
                    .unnamed()
                    .because(fault),
            );
            pending().await
        }
        outcome => outcome,
    }
}

pub trait Registry: 'static {
    fn conclude(&self, outcome: Result<(), Fault>);
}

struct Clerk<R>(R);

impl<R: Registry> Farewell for Clerk<R> {
    fn part(&self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        self.0.conclude(outcome);
        Ok(())
    }
}

pub async fn register_end(registry: impl Registry, work: Operation<()>) -> Result<(), Fault> {
    serve_alone(Rc::new(Clerk(registry)), work).await
}

pub trait Incumbent: 'static {
    fn step_down(&self);
}

pub async fn vacate_when_done(incumbent: impl Incumbent, work: Operation<()>) -> Result<(), Fault> {
    match work.await {
        Err(fault) if fault.code == ErrorCode::OPERATION_CANCELLED => Err(fault),
        Ok(()) | Err(_) => {
            incumbent.step_down();
            Ok(())
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Response {
    Prompt,
    Missing,
}

pub trait TraceWriter: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn interval(&self) -> f64;
    fn ping(&self) -> Operation<()>;
    fn publish(&self, response: Response);
}

pub async fn watch_trace_writer(writer: impl TraceWriter) -> Result<(), Fault> {
    loop {
        writer
            .host()
            .pause(writer.interval(), Priority::DEFAULT_DELAY)
            .await?;
        let response = match writer.ping().await {
            Ok(()) => Ok(Response::Prompt),
            Err(fault) if fault.code == ErrorCode::TIMED_OUT => Ok(Response::Missing),
            Err(fault) => Err(fault),
        }?;
        writer.publish(response);
    }
}

pub trait Cache: 'static {
    fn work(&self) -> Operation<()>;
    fn report_end(&self);
    fn report_failure(&self, fault: &Fault);
    fn restart(&self);
}

pub async fn keep_cache(cache: impl Cache) -> Result<(), Fault> {
    let mut serving = ControlFlow::Continue(());
    while serving.is_continue() {
        serving = match cache.work().await {
            Ok(()) => {
                cache.report_end();
                Ok(ControlFlow::Break(()))
            }
            Err(fault) => match fault.code {
                ErrorCode::PLEASE_REBOOT | ErrorCode::WORKER_REMOVED => {
                    cache.restart();
                    Ok(ControlFlow::Continue(()))
                }
                _ => {
                    cache.report_failure(&fault);
                    Err(fault)
                }
            },
        }?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Profiling {
    HeapDump,
    Switch,
    Run,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Position {
    AsAsked,
    On,
    Off,
}

pub trait Profiler: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn profiling(&self) -> Profiling;
    fn seconds(&self) -> f64;
    fn dump_heap(&self);
    fn switch(&self, position: Position) -> Result<(), Fault>;
}

pub async fn profile(profiler: impl Profiler) -> Result<(), Fault> {
    match profiler.profiling() {
        Profiling::HeapDump => {
            profiler.dump_heap();
            Ok(())
        }
        Profiling::Switch => profiler.switch(Position::AsAsked),
        Profiling::Run => {
            profiler.switch(Position::On)?;
            profiler
                .host()
                .pause(profiler.seconds(), Priority::DEFAULT_DELAY)
                .await?;
            profiler.switch(Position::Off)
        }
    }
}
