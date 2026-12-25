use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::prefixed};
use crustacean_runtime::{
    event::Reporter,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority as Turn,
};
use futures::FutureExt;

use crate::{
    catalog::{Location, Search},
    proxy::{Guest, Membership, Meter, Proxy, Tuning, since},
    queries::{Direction, Priority, Question, Rules, Service, Trouble, Wish},
    world::Formats,
};

pub type ContactOf<P> = <<P as Proxy>::World as Formats>::Contact;

pub trait LocationQuery<C>: Question {
    fn wish(&self) -> &Wish;
    fn answer(self, locations: &[Location<C>]);
}

pub trait LocationDesk: Proxy {
    type Query: LocationQuery<ContactOf<Self>>;

    fn next_location_query(&self) -> Operation<Self::Query>;
}

struct Quest {
    begin: Bytes,
    end: Option<Bytes>,
    limit: usize,
    direction: Direction,
}

impl Quest {
    fn new(wish: &Wish) -> Self {
        let prefix = wish
            .tenant
            .map_or_else(Bytes::new, |id| Bytes::copy_from_slice(&id.to_be_bytes()));
        Self {
            begin: prefixed(&prefix, &wish.begin),
            end: wish.end.as_ref().map(|end| prefixed(&prefix, end)),
            limit: usize::try_from(wish.limit).unwrap_or(0),
            direction: wish.direction,
        }
    }

    fn search(&self) -> Search<'_> {
        let (begin, limit) = (self.begin.as_ref(), self.limit);
        match (&self.end, self.direction) {
            (None, Direction::Upwards) => Search::Containing(begin),
            (None, Direction::Downwards) => Search::Before(begin),
            (Some(end), Direction::Upwards) => Search::Upwards { begin, end, limit },
            (Some(end), Direction::Downwards) => Search::Downwards { begin, end, limit },
        }
    }
}

pub struct LocationService;

async fn answer<P: LocationDesk>(proxy: P, query: P::Query) -> Result<(), Fault> {
    proxy.ready().await?;
    let wish = query.wish();
    let guest = Guest {
        tenant: wish.tenant,
        since: since(&proxy, wish.since),
        purpose: "GetKeyServerLocation",
    };
    proxy.host().pause(0.0, Turn::DEFAULT_ENDPOINT).await?;
    match guest.admitted(&proxy).await? {
        Membership::Stranger => {
            proxy.count(Meter::LocationsAnswered);
            query.refuse(Fault::genuine(ErrorCode::TENANT_NOT_FOUND));
        }
        Membership::Member => {
            let quest = Quest::new(wish);
            let locations = proxy.consult(|catalog| catalog.locate(quest.search()));
            query.answer(&locations);
            proxy.count(Meter::LocationsAnswered);
        }
    }
    Ok(())
}

impl<P: LocationDesk> Service<P> for LocationService {
    type Question = P::Query;

    const RULES: Rules = Rules {
        asked: Meter::LocationsAsked,
        answered: Meter::LocationsAnswered,
        refused: Meter::LocationsRefused,
        trouble: Trouble::InSimulation,
        line: 2760,
        probability: 0.001,
        overflow: c"ProxyLocationRequestThresholdExceeded",
        reporter: Reporter::Nobody,
    };

    fn capacity(tuning: &Tuning) -> i64 {
        tuning.locations_waiting
    }

    fn next(proxy: &P) -> Operation<P::Query> {
        proxy.next_location_query()
    }

    fn answer(proxy: P, query: P::Query) -> Operation<()> {
        answer(proxy, query).boxed_local()
    }

    fn priority(query: &P::Query, tuning: &Tuning) -> Priority {
        match query.wish().limit == tuning.distribution_limit {
            true => Priority::Vital,
            false => Priority::Usual,
        }
    }
}
