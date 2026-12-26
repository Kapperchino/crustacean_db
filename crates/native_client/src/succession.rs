use std::convert::Infallible;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};
use futures::{
    FutureExt,
    future::{Either, pending, select},
};

pub trait Succession: Host {
    fn generation(&self) -> Operation<()>;
    fn replaced(&self) -> Option<Operation<()>>;
    fn restart(&self);
}

enum Turn {
    Continued,
    Replaced,
}

type Settled<Other> = (Result<(), Fault>, Other);

fn turned<L, R>(turn: Either<Settled<L>, Settled<R>>) -> Result<Turn, Fault> {
    match turn {
        Either::Left((outcome, _)) => outcome.map(|()| Turn::Continued),
        Either::Right((outcome, _)) => outcome.map(|()| Turn::Replaced),
    }
}

pub async fn succeed(desk: impl Succession) -> Result<Infallible, Fault> {
    loop {
        let generation = desk.generation();
        let replaced = desk.replaced().unwrap_or_else(|| pending().boxed_local());
        match turned(select(generation, replaced).await)? {
            Turn::Continued => {}
            Turn::Replaced => desk.restart(),
        }
    }
}

pub trait Relay: Host {
    fn receive(&self) -> Operation<()>;
    fn changed(&self) -> Operation<()>;
    fn pass_on(&self);
}

pub async fn relay(desk: impl Relay) -> Result<Infallible, Fault> {
    let mut receiving = desk.receive();
    loop {
        match turned(select(&mut receiving, desk.changed()).await)? {
            Turn::Continued => Err(Fault::genuine(ErrorCode::INTERNAL_ERROR))?,
            Turn::Replaced => desk.pass_on(),
        }
    }
}

pub trait Enquiry: Host {
    fn ask(&self) -> Option<Operation<()>>;
    fn leader_changed(&self) -> Operation<()>;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Progress {
    Asking,
    Answered,
}

pub async fn enquire(desk: impl Enquiry) -> Result<(), Fault> {
    let mut progress = Progress::Asking;
    while progress == Progress::Asking {
        let asked = desk.ask().unwrap_or_else(|| pending().boxed_local());
        progress = match turned(select(asked, desk.leader_changed()).await)? {
            Turn::Continued => Progress::Answered,
            Turn::Replaced => Progress::Asking,
        };
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Acquaintance {
    Everyone,
    Same,
    Renewed,
}

impl Acquaintance {
    pub fn with<T: PartialEq>(proxies: &[T], known: &[T], most: usize) -> Self {
        match (proxies.len() > most, proxies == known) {
            (false, _) => Self::Everyone,
            (true, true) => Self::Same,
            (true, false) => Self::Renewed,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proxies_are_only_chosen_again_when_they_change() {
        assert_eq!(Acquaintance::with(&[1, 2], &[3], 2), Acquaintance::Everyone);
        assert_eq!(Acquaintance::with(&[1, 2], &[1, 2], 1), Acquaintance::Same);
        assert_eq!(
            Acquaintance::with(&[1, 2], &[2, 1], 1),
            Acquaintance::Renewed
        );
    }
}
