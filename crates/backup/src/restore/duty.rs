use std::{cell::Cell, future::pending, pin::pin};

use crustacean_runtime::{
    crew::Crew,
    event::{Event, Severity},
    fault::Fault,
    host::Operation,
    witness::witnessed,
};
use futures::future::{Either, select};

use super::role::Tenure;

pub const WAITING: &str = "[Init]";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Shift {
    Working,
    Leaving,
    Over,
}

impl From<Tenure> for Shift {
    fn from(tenure: Tenure) -> Self {
        match tenure {
            Tenure::Continues => Self::Working,
            Tenure::Ends => Self::Leaving,
        }
    }
}

pub trait Mailbox: 'static {
    type Letter;

    fn next(&self) -> Operation<Self::Letter>;
}

pub trait Duty {
    type Letter;

    fn topic(letter: &Self::Letter) -> &'static str;
    fn handle(&self, letter: Self::Letter, crew: &Crew) -> Result<Shift, Fault>;
    fn depart(&self);
    fn complain(&self, complaint: Complaint);
}

#[derive(Clone, Copy, Debug)]
pub struct Complaint {
    topic: &'static str,
    fault: Fault,
}

impl Complaint {
    pub fn severity(&self) -> Severity {
        match self.fault.code == Fault::CANCELLED.code {
            true => Severity::Alarm,
            false => Severity::Error,
        }
    }

    pub fn attach(&self, event: Event) -> Event {
        event.because(self.fault).detail(c"RequestType", self.topic)
    }
}

enum Arrival<T> {
    Letter(T),
    Departure,
}

async fn arrival<M: Mailbox>(
    mail: &M,
    crew: &Crew,
    shift: Shift,
) -> Result<Arrival<M::Letter>, Fault> {
    let departure = async {
        match shift {
            Shift::Working => pending().await,
            Shift::Leaving | Shift::Over => {}
        }
    };
    let work = select(mail.next(), crew.failure());
    match select(work, pin!(departure)).await {
        Either::Left((Either::Left((letter, _)), _)) => letter.map(Arrival::Letter),
        Either::Left((Either::Right((failure, _)), _)) => failure.map(|()| Arrival::Departure),
        Either::Right(((), _)) => Ok(Arrival::Departure),
    }
}

pub async fn serve<D: Duty>(
    duty: D,
    mail: impl Mailbox<Letter = D::Letter>,
    crew: Crew,
) -> Result<(), Fault> {
    let mut shift = Shift::Working;
    while shift != Shift::Over {
        let topic = Cell::new(WAITING);
        let complain = |fault| {
            let topic = topic.get();
            duty.complain(Complaint { topic, fault });
        };
        let round = witnessed(complain, async {
            match arrival(&mail, &crew, shift).await? {
                Arrival::Departure => {
                    duty.depart();
                    Ok(Shift::Over)
                }
                Arrival::Letter(letter) => {
                    topic.set(D::topic(&letter));
                    duty.handle(letter, &crew)
                }
            }
        })
        .await;
        shift = round.map_or(Shift::Over, |next| shift.max(next));
        if round.is_err() {
            crew.dismiss();
        }
    }
    Ok(())
}
