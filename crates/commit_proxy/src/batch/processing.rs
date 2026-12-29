use std::future::pending;

use crustacean_runtime::{
    calls::next_call,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use super::{
    Measure, Milestone, Phase, Queue, Visit,
    clock::Clock,
    effects::{
        Applied, Lock, Opening, Recovery, State, adopt_foreign, apply_own, check_shapes,
        settle_rulings,
    },
    writing::{Writing, assign, write_backup_logs, write_idempotency_ids},
};
use crate::pipeline::Room;

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Pace {
    pub operations: i64,
    pub estimate: f64,
    pub spent: f64,
    pub longest_unreported: f64,
}

impl Pace {
    fn is_slow(&self) -> bool {
        self.estimate.max(self.spent) >= self.longest_unreported
    }
}

pub trait Processing: Writing {
    fn begin_processing(&self);
    fn start_counting(&self);
    fn opening(&self) -> Result<Opening, Fault>;
    fn room(&self) -> Room;
    fn begin_waiting(&self);
    fn finish_waiting(&self);
    fn committed_enough(&self) -> Operation<()>;
    fn proxies_changed(&self) -> Operation<()>;
    fn ask_committed_version(&self) -> Operation<()>;
    fn adopt_committed_version(&self);
    fn spin_delay(&self) -> f64;
    fn take_state_messages(&self) -> Result<(), Fault>;
    fn push(&self) -> Result<(), Fault>;
    fn release_logging(&self);
    fn pace(&self, spent: f64) -> Pace;
    fn learn(&self, pace: Pace) -> f64;
    fn report_slow(&self, pace: Pace, learned: f64);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Processed {
    pub recovery: Recovery,
    pub lock: Lock,
    pub committed: usize,
}

pub async fn process(batch: &impl Processing) -> Result<Processed, Fault> {
    let host = batch.host();
    let entered = host.now();
    let _visit = Visit::begin(batch, Phase::Processing);
    batch.turn(Queue::Logs).await?;
    batch.begin_processing();
    let began = host.now();
    batch.measure(Measure::PostResolution, began - entered);
    if let Some(turn) = host.give_way(Priority::PROXY_COMMIT_YIELD1) {
        turn.await?;
    }
    let clock = Clock::start(host);
    batch.start_counting();
    batch.mark(Milestone::Processing);
    let opening = batch.opening()?;
    check_shapes(batch)?;
    let state = adopt_foreign(batch, opening)?;
    batch.mark(Milestone::ForeignEffects);
    let lock = settle_rulings(batch)?;
    batch.mark(Milestone::Rulings);
    let state = unless_recovering(state).await;
    let Applied { state, committed } = apply_own(batch, opening, state, lock).await?;
    batch.mark(Milestone::OwnEffects);
    let written = assign(batch, &clock, lock).await?;
    batch.mark(Milestone::Assigned);
    write_backup_logs(batch, &clock).await?;
    write_idempotency_ids(batch).await?;
    batch.finish_writing(written);
    wait_for_room(batch, &clock).await?;
    batch.take_state_messages()?;
    batch.mark(Milestone::StoredState);
    batch.push()?;
    match state.recovery {
        Recovery::Unforced => batch.release_logging(),
        Recovery::Forced => {}
    }
    learn_pace(batch, clock.stop());
    batch.measure(Measure::Processing, host.now() - began);
    Ok(Processed {
        recovery: state.recovery,
        lock,
        committed,
    })
}

async fn unless_recovering(state: State) -> State {
    match state.recovery {
        Recovery::Unforced => state,
        Recovery::Forced => pending().await,
    }
}

#[derive(Clone, Copy)]
enum Relief {
    Committed,
    ProxiesChanged,
    Version,
}

async fn wait_for_room(batch: &impl Processing, clock: &Clock<'_, impl Host>) -> Result<(), Fault> {
    let mut room = batch.room();
    match room {
        Room::Available => Ok(()),
        Room::Crowded => {
            clock.stop();
            while room == Room::Crowded {
                batch.begin_waiting();
                room = find_relief(batch).await?;
            }
            batch.finish_waiting();
            clock.resume();
            Ok(())
        }
    }
}

async fn find_relief(batch: &impl Processing) -> Result<Room, Fault> {
    let host = batch.host();
    let calls = [Relief::Committed, Relief::ProxiesChanged, Relief::Version];
    let listen = |relief| match relief {
        Relief::Committed => batch.committed_enough(),
        Relief::ProxiesChanged => batch.proxies_changed(),
        Relief::Version => batch.ask_committed_version(),
    };
    let (relief, heard) = next_call(&calls, listen).await;
    heard?;
    match relief {
        Relief::Committed => {
            if let Some(turn) = host.give_way(Priority::DEFAULT_YIELD) {
                turn.await?;
            }
            Ok(Room::Available)
        }
        Relief::ProxiesChanged => Ok(batch.room()),
        Relief::Version => {
            batch.adopt_committed_version();
            match batch.room() {
                Room::Available => {}
                Room::Crowded => {
                    host.pause(batch.spin_delay(), Priority::DEFAULT_DELAY)
                        .await?;
                }
            }
            Ok(batch.room())
        }
    }
}

fn learn_pace(batch: &impl Processing, spent: f64) {
    let pace = batch.pace(spent);
    if pace.operations > 0 {
        let learned = batch.learn(pace);
        if pace.is_slow() {
            batch.report_slow(pace, learned);
        }
    }
}
