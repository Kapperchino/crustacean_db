use std::collections::BTreeSet;

use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{
    TryFutureExt,
    future::{Either, pending, select},
};

use crate::history::Uid;

pub struct Joiner {
    pub id: Uid,
    pub address: String,
}

pub trait Reunion {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn members(&self) -> Vec<Uid>;
    fn joiner(&self) -> Operation<Joiner>;
    fn welcome(&self, place: usize);
    fn turn_away(&self);
}

enum News {
    Arrival(Joiner),
    Lateness,
}

struct Absentees<'a, R> {
    reunion: &'a R,
    waited_for: BTreeSet<Uid>,
    began: f64,
}

impl<R: Reunion> Absentees<'_, R> {
    fn receive(&mut self, joiner: &Joiner) {
        let members = self.reunion.members();
        let place = members.iter().position(|member| *member == joiner.id);
        let kind = place.map_or(c"TLogJoinedMeUnknown", |_| c"TLogJoinedMe");
        self.waited_for.remove(&joiner.id);
        self.reunion.host().report(
            Event::info(kind)
                .detail(c"TLog", joiner.id.abbreviated())
                .detail(c"Address", joiner.address.clone()),
        );
        match place {
            Some(place) => self.reunion.welcome(place),
            None => self.reunion.turn_away(),
        }
    }

    fn report(&self) {
        let host = self.reunion.host();
        self.waited_for.iter().for_each(|absent| {
            host.report(
                Event::new(Severity::Alarm, c"TLogRejoinSlow")
                    .detail(c"Elapsed", self.began - host.now())
                    .detail(c"LogId", absent.abbreviated()),
            );
        });
    }
}

pub async fn welcome_back(reunion: impl Reunion, patience: f64) -> Result<(), Fault> {
    let host = reunion.host();
    let began = host.now();
    let mut lateness = host.pause(patience, Priority::DEFAULT_DELAY);
    let mut absentees = Absentees {
        waited_for: reunion.members().into_iter().collect(),
        reunion: &reunion,
        began,
    };
    loop {
        let joiner = reunion.joiner().map_ok(News::Arrival);
        let late = (&mut lateness).map_ok(|()| News::Lateness);
        let news = match select(joiner, late).await {
            Either::Left((news, _)) => news?,
            Either::Right((news, _)) => news?,
        };
        match news {
            News::Arrival(joiner) => absentees.receive(&joiner),
            News::Lateness => {
                absentees.report();
                lateness = Box::pin(pending());
            }
        }
    }
}
