use std::ops::ControlFlow;

use crustacean_runtime::{
    calls::next_call,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    Unreachable,
    Undecided,
    Forwarded,
    Elected,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Record {
    Original,
    Intermediate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Contact {
    First,
    Repeated,
}

pub trait Coordinators: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn gather(&self) -> usize;
    fn ask(&self, coordinator: usize) -> Operation<()>;
    fn answer(&self) -> Answer;
    fn follow(&self);
    fn record(&self) -> Record;
    fn contact(&self) -> Contact;
    fn report_wrong_file(&self);
    fn keep_record(&self) -> Operation<()>;
    fn adopt_record(&self);
    fn adopt_leader(&self);
    fn reconnection_delay(&self) -> f64;
}

pub async fn follow_leader(coordinators: impl Coordinators) -> Result<(), Fault> {
    loop {
        follow_generation(&coordinators).await?;
    }
}

async fn follow_generation(coordinators: &impl Coordinators) -> Result<(), Fault> {
    let count = coordinators.gather();
    let mut asked = 0;
    let mut answered = 0;
    let mut following = ControlFlow::Continue(());
    while following.is_continue() {
        coordinators.ask(asked).await?;
        match coordinators.answer() {
            Answer::Forwarded => {
                coordinators.follow();
                following = ControlFlow::Break(());
            }
            Answer::Undecided => answered = asked,
            Answer::Elected => {
                settle_record(coordinators).await?;
                coordinators.adopt_leader();
                answered = asked;
            }
            Answer::Unreachable => {
                asked = (asked + 1) % count;
                if asked == answered {
                    let delay = coordinators.reconnection_delay();
                    coordinators
                        .host()
                        .pause(delay, Priority::DEFAULT_DELAY)
                        .await?;
                }
            }
        }
    }
    Ok(())
}

async fn settle_record(coordinators: &impl Coordinators) -> Result<(), Fault> {
    match coordinators.record() {
        Record::Original => Ok(()),
        Record::Intermediate => {
            match coordinators.contact() {
                Contact::First => coordinators.report_wrong_file(),
                Contact::Repeated => {}
            }
            coordinators.keep_record().await?;
            coordinators.adopt_record();
            Ok(())
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Leader {
    Reachable,
    Missing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Patience {
    Unlimited,
    Limited,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum News {
    Leader,
    Database,
    Failure,
    Timeout,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Delay {
    pub least: f64,
    pub most: f64,
}

pub trait Substitute: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn leader(&self) -> Leader;
    fn patience(&self) -> Patience;
    fn be_patient(&self);
    fn delay(&self) -> Delay;
    fn lose_patience_in(&self, seconds: f64);
    fn listen(&self, news: News) -> Operation<()>;
    fn stop_watching(&self);
    fn stand(&self) -> Operation<()>;
}

pub async fn stand_when_needed(substitute: impl Substitute) -> Result<(), Fault> {
    let order = [News::Leader, News::Database, News::Failure, News::Timeout];
    let mut waiting = ControlFlow::Continue(());
    while waiting.is_continue() {
        match (substitute.leader(), substitute.patience()) {
            (Leader::Reachable, _) => substitute.be_patient(),
            (Leader::Missing, Patience::Limited) => {}
            (Leader::Missing, Patience::Unlimited) => {
                let Delay { least, most } = substitute.delay();
                let seconds = substitute.host().uniform().mul_add(most - least, least);
                substitute.lose_patience_in(seconds);
            }
        }
        let (news, arrived) = next_call(&order, |news| substitute.listen(news)).await;
        arrived?;
        waiting = match news {
            News::Timeout => ControlFlow::Break(()),
            News::Leader | News::Database | News::Failure => ControlFlow::Continue(()),
        };
    }
    substitute.stop_watching();
    substitute.stand().await
}
