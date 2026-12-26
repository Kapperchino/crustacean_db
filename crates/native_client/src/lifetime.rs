use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    witness::witnessed,
};
use futures::{
    FutureExt,
    future::{Either, select},
};

const FIRST_API_THAT_STAYS_COMMITTED: i32 = 410;
const FIRST_API_THAT_STAYS_FAILED: i32 = 610;
const LONGEST_FLIGHT: f64 = 5.0;
const PAST_THE_END: f64 = 0.0001;
const TIMED_OUT: Fault = Fault::genuine(ErrorCode::TRANSACTION_TIMED_OUT);
const CANCELLED: Fault = Fault::genuine(ErrorCode::TRANSACTION_CANCELLED);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Manner {
    WithOwnWrites,
    Directly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Retries {
    pub made: i32,
    pub most: i32,
}

impl Retries {
    const UNLIMITED: i32 = -1;

    pub fn are_exhausted(self) -> bool {
        self.most != Self::UNLIMITED && self.made >= self.most
    }
}

pub trait Session: Host {
    fn api_version(&self) -> i32;
    fn interruption(&self) -> Operation<()>;
    fn interrupted(&self) -> Option<Fault>;
    fn interrupt(&self, fault: Fault);
    fn renew(&self);

    fn begin_commit(&self);
    fn withdraw_commit(&self);
    fn commit_special_keys(&self) -> Option<Operation<()>>;
    fn reads_finished(&self) -> Operation<()>;
    fn manner(&self) -> Manner;
    fn stash_ranges(&self);
    fn hand_over_writes(&self) -> Result<(), Fault>;
    fn loses_commit(&self, manner: Manner) -> bool;
    fn lose_commit(&self);
    fn commit(&self) -> Operation<()>;
    fn log_success(&self);
    fn start_over(&self);
    fn discard(&self);

    fn complain(&self, fault: Fault);
    fn retries(&self) -> Retries;
    fn keep_retries(&self, made: i32);
    fn recover(&self, fault: Fault) -> Operation<()>;
    fn log_retry(&self, fault: Fault);
}

async fn unless_interrupted(
    session: &impl Session,
    work: impl FnOnce() -> Operation<()>,
) -> Result<(), Fault> {
    let interruption = session.interruption();
    match select(interruption, work()).await {
        Either::Left((outcome, _)) | Either::Right((outcome, _)) => outcome,
    }
}

pub async fn commit(session: impl Session) -> Result<(), Fault> {
    let forgets = session.api_version() < FIRST_API_THAT_STAYS_COMMITTED;
    let withdraw = |_| {
        if forgets {
            session.withdraw_commit();
            if session.interrupted().is_none() {
                session.discard();
                session.renew();
            }
        }
    };
    let work = async {
        session.begin_commit();
        if let Some(special) = session.commit_special_keys() {
            special.await?;
        }
        unless_interrupted(&session, || session.reads_finished()).await?;
        prepare(&session)?;
        unless_interrupted(&session, || session.commit()).await?;
        session.log_success();
        if forgets {
            session.start_over();
        }
        Ok(())
    };
    witnessed(withdraw, work).await
}

fn prepare(session: &impl Session) -> Result<(), Fault> {
    let manner = session.manner();
    match manner {
        Manner::WithOwnWrites => session.hand_over_writes(),
        Manner::Directly => {
            session.stash_ranges();
            session.interrupted().map_or(Ok(()), Err)
        }
    }?;
    match session.loses_commit(manner) {
        true => {
            session.lose_commit();
            Err(TIMED_OUT)
        }
        false => Ok(()),
    }
}

pub async fn retry(session: impl Session, fault: Fault) -> Result<(), Fault> {
    session.complain(fault);
    let give_up = |_| match (
        session.interrupted(),
        session.api_version() >= FIRST_API_THAT_STAYS_FAILED,
    ) {
        (Some(_), _) => {}
        (None, true) => session.interrupt(CANCELLED),
        (None, false) => session.renew(),
    };
    let work = async {
        session.interrupted().map_or(Ok(()), Err)?;
        let retries = session.retries();
        session.keep_retries(retries.made.saturating_add(1));
        (!retries.are_exhausted()).then_some(()).ok_or(fault)?;
        unless_interrupted(&session, || session.recover(fault)).await?;
        session.log_retry(fault);
        session.renew();
        Ok(())
    };
    witnessed(give_up, work)
        .await
        .map_err(|fault| match fault.code {
            ErrorCode::BROKEN_PROMISE => CANCELLED,
            _ => fault,
        })
}

pub trait Flight: Host {
    fn read_version(&self) -> Operation<()>;
    fn interrupt(&self, fault: Fault);
    fn commit(&self) -> Operation<()>;
}

pub async fn finish_lost_commit(flight: impl Flight) -> Result<(), Fault> {
    flight.read_version().await?;
    flight.interrupt(TIMED_OUT);
    let remaining = flight.uniform() * LONGEST_FLIGHT;
    flight.pause(remaining, Priority::DEFAULT_DELAY).await?;
    flight.report(Event::info(c"ClientBuggifyInFlightCommit").unnamed());
    flight.commit().await
}

pub trait Deadline: Host {
    fn interrupt(&self, fault: Fault);
}

pub async fn expire(deadline: impl Deadline, end: f64, interval: f64) -> Result<(), Fault> {
    while deadline.now() < end {
        let now = deadline.now();
        let until = (end + PAST_THE_END).min(now + interval);
        deadline
            .pause((until - now).max(0.0), Priority::DEFAULT_DELAY)
            .await?;
    }
    deadline.interrupt(TIMED_OUT);
    Err(TIMED_OUT)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Sighting {
    Expected,
    Overwritten,
}

pub trait Watched: Host {
    fn read(&self) -> Operation<()>;
    fn finish_reading(&self);
    fn interruption(&self) -> Operation<()>;
    fn triggered(&self) -> Operation<()>;
    fn trigger(&self);
    fn adopt(&self) -> Sighting;
    fn watch(&self) -> Result<Operation<()>, Fault>;
}

async fn first_sighting(watched: &impl Watched, read: &mut Operation<()>) -> Result<(), Fault> {
    let answered = select(watched.interruption(), read);
    match select(answered, watched.triggered()).await {
        Either::Left((Either::Left((outcome, _)) | Either::Right((outcome, _)), _))
        | Either::Right((outcome, _)) => outcome,
    }
}

pub async fn watch(watched: impl Watched) -> Result<(), Fault> {
    let mut read = watched.read();
    let sighted = first_sighting(&watched, &mut read);
    witnessed(|_| watched.finish_reading(), sighted).await?;
    match watched.triggered().now_or_never() {
        Some(triggered) => {
            watched.finish_reading();
            triggered
        }
        None => match watched.adopt() {
            Sighting::Overwritten => {
                watched.trigger();
                watched.finish_reading();
                Ok(())
            }
            Sighting::Expected => {
                let change = watched.watch();
                watched.finish_reading();
                change?.await
            }
        },
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Written<'a> {
    Known(Option<&'a [u8]>),
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Reaction {
    Forget,
    Trigger,
    Remember,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Expectation<'a> {
    Triggered,
    Waiting {
        read: Option<Option<&'a [u8]>>,
        written: Option<Option<&'a [u8]>>,
    },
}

impl Expectation<'_> {
    pub fn reaction(self, value: Written<'_>) -> Reaction {
        match (self, value) {
            (Self::Triggered, _) => Reaction::Forget,
            (Self::Waiting { .. }, Written::Unknown) => Reaction::Trigger,
            (Self::Waiting { read, written }, Written::Known(value)) => {
                let differs = |seen: Option<Option<&[u8]>>| seen.is_some_and(|seen| seen != value);
                match differs(written) || differs(read) {
                    true => Reaction::Trigger,
                    false => Reaction::Remember,
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum End {
    Settled,
    Sought,
}

pub trait Passage: Host {
    fn last_key(&self) -> Bytes;
    fn find_end(&self) -> Operation<Bytes>;
    fn move_end(&self, end: &Bytes);
    fn read(&self) -> Operation<()>;
    fn rows(&self) -> usize;
    fn key(&self, row: usize) -> Bytes;
    fn keep(&self, rows: usize);
}

pub async fn read_through(passage: impl Passage, end: End) -> Result<(), Fault> {
    match end {
        End::Settled => {}
        End::Sought => {
            let end = passage.find_end().await?;
            passage.move_end(&end.min(passage.last_key()));
        }
    }
    passage.read().await?;
    let last_key = passage.last_key();
    let rows = passage.rows();
    let visible = (0..rows)
        .rev()
        .find(|row| passage.key(*row) < last_key)
        .map_or(0, |row| row + 1);
    if visible < rows {
        passage.keep(visible);
    }
    Ok(())
}
