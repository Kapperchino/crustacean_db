use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    calls::next_call,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use super::{BatchDesk, Measure, Phase, Visit};

pub trait Logging: BatchDesk {
    fn logged(&self) -> Operation<()>;
    fn overtaken(&self) -> Operation<()>;
    fn adopt_known_committed(&self);
    fn note_latency(&self);
    fn pop_state_messages(&self) -> Result<(), Fault>;
}

#[derive(Clone, Copy)]
enum Ending {
    Logged,
    Overtaken,
}

pub async fn log(batch: &impl Logging) -> Result<(), Fault> {
    let host = batch.host();
    let began = host.now();
    let _visit = Visit::begin(batch, Phase::Logging);
    let listen = |ending| match ending {
        Ending::Logged => batch.logged(),
        Ending::Overtaken => batch.overtaken(),
    };
    let (ending, heard) = next_call(&[Ending::Logged, Ending::Overtaken], listen).await;
    heard.map_err(|fault| match fault.code {
        ErrorCode::BROKEN_PROMISE => Fault::genuine(ErrorCode::TLOG_FAILED),
        _ => fault,
    })?;
    match ending {
        Ending::Logged => batch.adopt_known_committed(),
        Ending::Overtaken => {}
    }
    batch.note_latency();
    if let Some(turn) = host.give_way(Priority::PROXY_COMMIT_YIELD2) {
        turn.await?;
    }
    batch.pop_state_messages()?;
    batch.measure(Measure::Logging, host.now() - began);
    Ok(())
}
