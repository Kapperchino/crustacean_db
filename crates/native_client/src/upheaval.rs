use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::TryFutureExt;

use crate::race::first;

const QUORUM_PATIENCE: f64 = 3.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Refused,
    Granted,
}

#[derive(Clone, Copy)]
enum Event {
    Answered,
    Silence,
}

async fn within(
    host: &impl Host,
    patience: f64,
    answer: impl Future<Output = Result<(), Fault>>,
) -> Result<Event, Fault> {
    let silence = async { host.pause(patience, Priority::DEFAULT_DELAY).await };
    first(
        answer.map_ok(|()| Event::Answered),
        silence.map_ok(|()| Event::Silence),
    )
    .await
}

pub trait Exclusion: Host {
    fn ask_distributor(&self) -> Operation<()>;
    fn ask_coordinators(&self);
    fn quorum(&self) -> Operation<()>;
    fn lament_silence(&self);
    fn conclude(&self);
}

pub async fn weigh_exclusion(exclusion: impl Exclusion) -> Result<(), Fault> {
    exclusion.ask_distributor().await?;
    exclusion.ask_coordinators();
    match within(&exclusion, QUORUM_PATIENCE, exclusion.quorum()).await? {
        Event::Answered => exclusion.conclude(),
        Event::Silence => exclusion.lament_silence(),
    }
    Ok(())
}

pub trait Knock: Host {
    fn take_turn(&self) -> Operation<()>;
    fn hold_turn(&self);
    fn ask(&self) -> Operation<()>;
    fn settle(&self, verdict: Verdict);
}

pub async fn knock(knock: impl Knock, patience: f64) -> Result<(), Fault> {
    knock.take_turn().await?;
    knock.hold_turn();
    knock.settle(match within(&knock, patience, knock.ask()).await? {
        Event::Answered => Verdict::Granted,
        Event::Silence => Verdict::Refused,
    });
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Worker {
    Unknown,
    Known,
}

pub trait Reboot: Host {
    fn list_workers(&self) -> Operation<()>;
    fn requested(&self) -> usize;
    fn worker(&self, place: usize) -> Worker;
    fn knock(&self, place: usize);
    fn all_heard(&self) -> Operation<()>;
    fn silent(&self) -> usize;
    fn send(&self, place: usize);
    fn settle(&self, verdict: Verdict);
}

async fn reach_all(reboot: &impl Reboot) -> Result<Verdict, Fault> {
    let is_known = (0..reboot.requested()).all(|place| {
        let worker = reboot.worker(place);
        if worker == Worker::Known {
            reboot.knock(place);
        }
        worker == Worker::Known
    });
    match is_known {
        false => Ok(Verdict::Refused),
        true => {
            reboot.all_heard().await?;
            Ok(match reboot.silent() {
                0 => Verdict::Granted,
                _ => Verdict::Refused,
            })
        }
    }
}

pub async fn reboot(reboot: impl Reboot) -> Result<(), Fault> {
    reboot.list_workers().await?;
    let verdict = reach_all(&reboot).await?;
    if verdict == Verdict::Granted {
        (0..reboot.requested()).for_each(|place| reboot.send(place));
    }
    reboot.settle(verdict);
    Ok(())
}
