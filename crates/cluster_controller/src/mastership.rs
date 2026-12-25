use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::future::{Either, select};

use crate::{class::Fitness, office::Reply, scene::Patience};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Residence {
    Controller,
    Elsewhere,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Nominee {
    pub fitness: Fitness,
    pub residence: Residence,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Suitability {
    Proper,
    Makeshift,
}

impl Nominee {
    fn suitability(self, expected: Fitness) -> Suitability {
        match (self.residence, self.fitness > expected) {
            (Residence::Elsewhere, false) => Suitability::Proper,
            _ => Suitability::Makeshift,
        }
    }
}

pub trait Throne {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn patience(&self) -> Patience;
    fn nominate(&self) -> Result<Nominee, Fault>;
    fn summon(&self) -> Operation<Reply>;
    fn forced_failure(&self) -> Operation<()>;
    fn crown(&self);
}

#[derive(Clone, Copy, Debug)]
pub struct Protocol {
    pub expected: Fitness,
    pub retry: f64,
    pub spin: f64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Interregnum {
    Nominating,
    Summoning,
    Pausing { seconds: f64 },
    Over,
}

pub struct Mastership<T> {
    pub throne: T,
    pub protocol: Protocol,
}

impl<T: Throne> Mastership<T> {
    pub async fn settle(self) -> Result<(), Fault> {
        let mut interregnum = Interregnum::Nominating;
        while interregnum != Interregnum::Over {
            interregnum = self.step(interregnum).await?;
        }
        Ok(())
    }

    async fn step(&self, interregnum: Interregnum) -> Result<Interregnum, Fault> {
        match interregnum {
            Interregnum::Nominating => self.nominate(),
            Interregnum::Summoning => self.summon().await,
            Interregnum::Pausing { seconds } => {
                let host = self.throne.host();
                host.pause(seconds, Priority::DEFAULT_DELAY).await?;
                Ok(Interregnum::Nominating)
            }
            Interregnum::Over => Ok(Interregnum::Over),
        }
    }

    fn nominate(&self) -> Result<Interregnum, Fault> {
        let nominee = self.throne.nominate()?;
        let suitability = nominee.suitability(self.protocol.expected);
        Ok(match (suitability, self.throne.patience()) {
            (Suitability::Makeshift, Patience::Waiting) => {
                let event = Event::info(c"RecruitNewMaster");
                let host = self.throne.host();
                host.report(event.detail(c"Fitness", nominee.fitness as i64));
                Interregnum::Pausing {
                    seconds: self.protocol.retry,
                }
            }
            _ => Interregnum::Summoning,
        })
    }

    async fn summon(&self) -> Result<Interregnum, Fault> {
        let reply = match select(self.throne.summon(), self.throne.forced_failure()).await {
            Either::Left((reply, _)) => reply?,
            Either::Right((forced, _)) => forced.map(|()| Reply::Declined)?,
        };
        Ok(match reply {
            Reply::Accepted => {
                self.throne.crown();
                Interregnum::Over
            }
            Reply::Declined => Interregnum::Pausing {
                seconds: self.protocol.spin,
            },
        })
    }
}
