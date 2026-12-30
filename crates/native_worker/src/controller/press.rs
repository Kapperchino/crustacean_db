use std::{cell::RefCell, rc::Rc};

use crustacean_cluster_controller::broadcast::{Audience, Newsroom, Press, Readership};
use crustacean_native_network::station::Native;
use crustacean_runtime::{
    event::Event,
    host::{Host, Operation},
    promise::Promised,
};
use crustacean_wire::{address::Endpoint, streaming::Streamed};
use futures::{FutureExt, future::pending};

use super::court::Court;
use crate::information::broadcast;

const GATHERING: f64 = 0.1;

#[derive(Default)]
struct Watch {
    revision: Option<Promised<()>>,
    subscription: Option<Promised<()>>,
}

pub struct NativeNewsroom {
    court: Rc<Court>,
    watch: RefCell<Watch>,
    readers: RefCell<Vec<Endpoint>>,
    missed: Rc<RefCell<Vec<Endpoint>>>,
}

fn awaited(promised: Option<Promised<()>>) -> Operation<()> {
    promised.map_or(pending().boxed_local(), FutureExt::boxed_local)
}

impl Newsroom for NativeNewsroom {
    type Host = Native;

    fn host(&self) -> &Native {
        self.court.host()
    }

    fn listen(&self) {
        self.watch.replace(Watch {
            revision: Some(self.court.news.next_change()),
            subscription: Some(self.court.subscription.next()),
        });
    }

    fn revision(&self) -> Operation<()> {
        awaited(self.watch.borrow().revision.clone())
    }

    fn subscription(&self) -> Operation<()> {
        awaited(self.watch.borrow().subscription.clone())
    }

    fn address(&self, audience: Audience) {
        let subscribers = self.court.readers.borrow_mut().take();
        let readers = match audience {
            Audience::Subscribers => subscribers,
            Audience::Everyone => {
                let roll = self.court.roll.borrow();
                let workers = roll.values().map(|enrolled| &enrolled.details.worker);
                workers
                    .map(|worker| worker.database_info.endpoint.clone())
                    .collect()
            }
        };
        self.readers.replace(readers);
    }

    fn send(&self) -> Operation<usize> {
        let news = self.court.news.get().0;
        let lifetime = &news.master_lifetime;
        let lifetime = format!(
            "{}#{}",
            lifetime.cluster_controller.abbreviated(),
            lifetime.count
        );
        let started = Event::info(c"DBInfoStartBroadcast")
            .about(self.court.about())
            .detail(c"MasterLifetime", lifetime);
        self.host().report(started);
        let network = self.court.household.network.clone();
        let readers = self.readers.borrow().clone();
        let missed = self.missed.clone();
        async move {
            let left = broadcast(network, news.streamed(), readers).await?;
            let count = left.len();
            missed.replace(left);
            Ok(count)
        }
        .boxed_local()
    }

    fn resubscribe(&self, readership: Readership) {
        let readers = match readership {
            Readership::Missed => self.missed.borrow().clone(),
            Readership::Whole => self.readers.borrow().clone(),
        };
        let mut wanting = self.court.readers.borrow_mut();
        readers.into_iter().for_each(|reader| wanting.want(reader));
    }

    fn remind(&self) {
        self.court.subscription.fire();
    }
}

pub fn press(court: &Rc<Court>) -> Press<NativeNewsroom> {
    Press {
        newsroom: NativeNewsroom {
            court: court.clone(),
            watch: RefCell::default(),
            readers: RefCell::default(),
            missed: Rc::default(),
        },
        gathering: GATHERING,
    }
}
