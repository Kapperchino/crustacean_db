use std::rc::Rc;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    calls::next_call,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    term::{Farewell, attend},
};
use futures::future::{Either, pending, select};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Call {
    Read,
    Set,
    Clear,
    Commit,
    ReadPrefix,
    ReadRange,
    Measure,
    Error,
    Closure,
    Dispose,
    Close,
}

const CALLS: [Call; 11] = [
    Call::Read,
    Call::Set,
    Call::Clear,
    Call::Commit,
    Call::ReadPrefix,
    Call::ReadRange,
    Call::Measure,
    Call::Error,
    Call::Closure,
    Call::Dispose,
    Call::Close,
];

pub trait StoreDesk: 'static {
    fn open(&self) -> Operation<()>;
    fn introduce(&self);
    fn listen(&self, call: Call) -> Operation<()>;
    fn answer(&self, call: Call) -> Result<(), Fault>;
    fn announce_closure(&self);
    fn report_cancellation(&self);
    fn report_failure(&self, fault: Fault);
}

struct Counter<D>(D);

impl<D: StoreDesk> Farewell for Counter<D> {
    fn part(&self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        match outcome {
            Err(Fault::CANCELLED) => {
                self.0.report_cancellation();
                self.0.announce_closure();
                Ok(())
            }
            outcome => outcome.inspect_err(|fault| self.0.report_failure(*fault)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Serving,
    Over,
}

pub async fn serve_store(desk: impl StoreDesk) -> Result<(), Fault> {
    desk.open().await?;
    desk.introduce();
    let counter = Rc::new(Counter(desk));
    attend(counter.clone(), async move {
        let mut stage = Stage::Serving;
        while stage == Stage::Serving {
            stage = serve_once(&counter.0).await?;
        }
        Ok(())
    })
    .await
}

async fn serve_once(desk: &impl StoreDesk) -> Result<Stage, Fault> {
    let (call, heard) = next_call(&CALLS, |call| desk.listen(call)).await;
    heard?;
    desk.answer(call)?;
    match call {
        Call::Dispose | Call::Close => {
            desk.announce_closure();
            Ok(Stage::Over)
        }
        _ => Ok(Stage::Serving),
    }
}

pub trait Relay: 'static {
    fn result(&self) -> Operation<()>;
    fn deliver(&self);
    fn refuse(&self, fault: Fault);
}

struct Carrier<R>(R);

impl<R: Relay> Farewell for Carrier<R> {
    fn part(&self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        if let Err(fault) = outcome {
            self.0.refuse(fault);
        }
        Ok(())
    }
}

pub async fn forward(relay: impl Relay) -> Result<(), Fault> {
    let carrier = Rc::new(Carrier(relay));
    attend(carrier.clone(), async move {
        carrier.0.result().await?;
        carrier.0.deliver();
        Ok(())
    })
    .await
}

pub trait CommitRelay: 'static {
    fn closure(&self) -> Operation<()>;
    fn commit(&self) -> Operation<()>;
    fn deliver(&self);
    fn withdraw(&self);
    fn refuse(&self, fault: Fault);
}

struct Clerk<R>(R);

impl<R: CommitRelay> Farewell for Clerk<R> {
    fn part(&self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        if let Err(fault) = outcome {
            self.0.refuse(fault);
        }
        Ok(())
    }
}

pub async fn conclude_commit(relay: impl CommitRelay) -> Result<(), Fault> {
    let clerk = Rc::new(Clerk(relay));
    attend(clerk.clone(), async move {
        let relay = &clerk.0;
        match select(relay.closure(), relay.commit()).await {
            Either::Left((closed, _)) => closed.map(|()| relay.withdraw()),
            Either::Right((committed, _)) => committed.map(|()| relay.deliver()),
        }
    })
    .await
}

pub trait ProcessDesk: 'static {
    fn start(&self);
    fn registration(&self) -> Operation<()>;
    fn exit(&self) -> Operation<i32>;
    fn adopt(&self);
}

pub async fn run_process(desk: impl ProcessDesk) -> Result<i32, Fault> {
    desk.start();
    match select(desk.registration(), desk.exit()).await {
        Either::Left((registered, _)) => {
            registered?;
            desk.adopt();
            desk.exit().await
        }
        Either::Right((code, _)) => code.and_then(|code| match code {
            0 => Err(Fault::violated(
                "a store's process does not end before it is ready",
            )),
            code => Ok(code),
        }),
    }
}

pub trait LaunchDesk: 'static {
    fn begin(&self);
    fn readiness(&self) -> Operation<()>;
    fn open(&self) -> Operation<()>;
    fn adopt(&self);
}

pub async fn launch_store(desk: impl LaunchDesk) -> Result<(), Fault> {
    desk.begin();
    desk.readiness().await?;
    desk.open().await?;
    desk.adopt();
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    Reachable,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Patience {
    pub longest_launch: f64,
    pub check_interval: f64,
}

pub trait Watchman: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn patience(&self) -> Patience;
    fn launched(&self) -> Operation<()>;
    fn ask_for_errors(&self);
    fn answered(&self) -> Operation<()>;
    fn judge_answer(&self) -> Result<(), Fault>;
    fn exit(&self) -> Operation<i32>;
    fn reach(&self) -> Reach;
    fn report_slow_launch(&self);
    fn report_exit(&self, code: i32);
    fn report_stuck(&self);
}

const REBOOT: Fault = Fault::genuine(ErrorCode::PLEASE_REBOOT_KV_STORE);

pub async fn watch_store(watchman: impl Watchman) -> Result<(), Fault> {
    watch(watchman).await?;
    pending().await
}

async fn watch(watchman: impl Watchman) -> Result<(), Fault> {
    let Patience {
        longest_launch,
        check_interval,
    } = watchman.patience();
    let host = watchman.host();
    let pause = |seconds| host.pause(seconds, Priority::DEFAULT_DELAY);
    match select(watchman.launched(), pause(longest_launch)).await {
        Either::Left((launched, _)) => launched,
        Either::Right((elapsed, _)) => elapsed.and_then(|()| {
            watchman.report_slow_launch();
            Err(REBOOT)
        }),
    }?;
    let mut check = pause(check_interval);
    watchman.ask_for_errors();
    let mut settled = None;
    while settled.is_none() {
        let ends = select(watchman.answered(), watchman.exit());
        settled = match select(ends, &mut check).await {
            Either::Left((Either::Left((answered, _)), _)) => {
                Some(answered.and_then(|()| watchman.judge_answer()))
            }
            Either::Left((Either::Right((code, _)), _)) => Some(code.and_then(|code| {
                watchman.report_exit(code);
                match code {
                    0 => Ok(()),
                    _ => Err(REBOOT),
                }
            })),
            Either::Right((elapsed, _)) => {
                elapsed?;
                match watchman.reach() {
                    Reach::Failed => {
                        watchman.report_stuck();
                        Err(REBOOT)
                    }
                    Reach::Reachable => Ok(()),
                }?;
                check = pause(check_interval);
                None
            }
        };
    }
    settled.expect("the store's end was seen")
}

pub trait ClosureDesk: 'static {
    fn launched(&self) -> Operation<()>;
    fn closed(&self) -> Operation<()>;
    fn report_closed(&self);
    fn report_failure(&self, fault: Fault);
}

struct Doorman<D>(D);

impl<D: ClosureDesk> Farewell for Doorman<D> {
    fn part(&self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        outcome.inspect_err(|fault| self.0.report_failure(*fault))
    }
}

pub async fn await_closure(desk: impl ClosureDesk) -> Result<(), Fault> {
    let doorman = Rc::new(Doorman(desk));
    attend(doorman.clone(), async move {
        doorman.0.launched().await?;
        doorman.0.closed().await?;
        doorman.0.report_closed();
        Ok(())
    })
    .await
}
