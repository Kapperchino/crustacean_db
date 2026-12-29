use std::{cell::RefCell, rc::Rc};

use crustacean_core::version::Version;
use crustacean_native_client::feed::relay::{Delivery, Relay};
use crustacean_native_network::station::Native;
use crustacean_runtime::{
    host::{Hosted, Operation},
    promise::Promise,
};
use crustacean_wire::{domain::Flag, interface::feeds::ChangeFeedStreamReply};
use futures::FutureExt;

use crate::feeds::{
    course::Source,
    pursuit::{Pursuer, Round},
    server::Server,
};

#[derive(Clone)]
pub struct Courier {
    pursuer: Pursuer,
    replaced: Promise<()>,
    source: Source,
    server: Rc<Server>,
    heard: Rc<RefCell<Option<ChangeFeedStreamReply>>>,
}

impl Courier {
    pub fn new(pursuer: &Pursuer, round: &Round) -> Self {
        Self {
            pursuer: pursuer.clone(),
            replaced: round.replaced.clone(),
            source: round.sources[0].clone(),
            server: round.servers[0].clone(),
            heard: Rc::default(),
        }
    }
}

impl Hosted for Courier {
    type Host = Native;

    fn host(&self) -> &Native {
        self.pursuer.host()
    }
}

impl Relay for Courier {
    fn failed(&self) -> Operation<()> {
        self.source.failed().boxed_local()
    }

    fn is_current(&self) -> bool {
        !self.replaced.is_settled()
    }

    fn is_consumed(&self) -> bool {
        self.pursuer.0.course.batches.is_empty()
    }

    fn consumed(&self) -> Operation<()> {
        self.pursuer.0.course.batches.emptied().boxed_local()
    }

    fn returned(&self) -> Version {
        self.pursuer.0.course.returned.get()
    }

    fn next(&self) -> Version {
        self.pursuer.0.begin.get()
    }

    fn advance(&self, version: Version) {
        self.pursuer.0.course.returned.set(version);
    }

    fn hear(&self) -> Operation<()> {
        let courier = self.clone();
        async move {
            let reply = courier.source.next().await?;
            courier.heard.replace(Some(reply));
            Ok(())
        }
        .boxed_local()
    }

    fn adopt(&self) -> Delivery {
        let heard = self.heard.borrow();
        let batches = heard.iter().flat_map(|reply| &reply.mutations);
        let versions = || batches.clone().map(|batch| batch.version);
        let (first, last) = (versions().next(), versions().next_back());
        let delivery = Delivery {
            first: first.unwrap_or(Version::NONE),
            last: last.unwrap_or(Version::NONE),
            least_of_server: heard
                .as_ref()
                .map_or(Version::NONE, |reply| reply.minimum_stream_version),
            has_mutations: batches.clone().any(|batch| !batch.mutations.is_empty()),
            is_latest: heard
                .as_ref()
                .is_some_and(|reply| reply.at_latest_version == Flag::On),
        };
        self.pursuer.0.begin.set(Version(delivery.last.0 + 1));
        heard
            .iter()
            .for_each(|reply| self.pursuer.0.course.note_popped(reply.popped_version));
        delivery
    }

    fn deliver(&self) {
        let heard = self.heard.take();
        heard
            .into_iter()
            .for_each(|reply| self.pursuer.0.course.batches.put(reply.mutations));
    }

    fn catch_up(&self) {
        self.pursuer.0.course.behind.set(0);
    }

    fn server_version(&self) -> Version {
        self.server.version()
    }

    fn raise_server(&self, version: Version) {
        self.server.raise(version);
    }
}
