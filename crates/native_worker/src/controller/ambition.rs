use std::rc::Rc;

use bytes::Bytes;
use crustacean_coordination::{
    campaign::Ambition,
    identity::Identity,
    leader::{Leader, Rank, Route},
};
use crustacean_native_coordinator::audience::Elected;
use crustacean_runtime::{
    event::Event,
    host::{Host, Operation},
};
use crustacean_wire::domain::Flag;
use futures::FutureExt;

use crate::{household::Household, whereabouts::Whereabouts};

pub struct Aspirant {
    pub household: Rc<Household>,
    pub whereabouts: Whereabouts,
}

impl Ambition for Aspirant {
    fn rank(&self) -> Rank {
        let priority = self.household.priority.get();
        let excluded = u8::from(priority.is_excluded == Flag::On);
        Rank::new(
            priority.class_fitness,
            excluded,
            priority.datacenter_fitness,
        )
    }

    fn next_rank(&self) -> Operation<()> {
        self.household.priority.next_change().boxed_local()
    }

    fn announce(&self, information: &Bytes) {
        let leader = (!information.is_empty()).then(|| {
            Elected(Leader {
                change: Identity::NONE,
                information: information.clone(),
                route: Route::Here,
            })
        });
        self.household.foyer.leader.set(leader);
    }

    fn record_name(&self) -> Bytes {
        self.whereabouts.file().into()
    }

    fn note_connected(&self) {}

    fn adopt(&self, connection: &Bytes) -> Operation<()> {
        let moved = self.whereabouts.move_to(connection).inspect(|()| {
            let forwarded = Event::info(c"LeaderForwarding")
                .unnamed()
                .detail(c"ConnStr", self.whereabouts.current().to_string())
                .tracked("LeaderForwarding".to_owned());
            self.household.host().report(forwarded);
        });
        async move { moved }.boxed_local()
    }
}
