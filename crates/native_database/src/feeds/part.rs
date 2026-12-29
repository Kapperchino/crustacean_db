use std::{cell::RefCell, rc::Rc};

use crustacean_core::version::Version;
use crustacean_native_client::feed::{
    cursor::Reply,
    part::{Arrival, Head, Part},
};
use crustacean_native_network::station::Native;
use crustacean_runtime::{
    conveyor::Conveyor,
    fault::Fault,
    host::{Hosted, Operation},
    promise::Promise,
};
use crustacean_wire::{
    domain::Flag,
    interface::feeds::{ChangeFeedStreamReply, VersionedMutations},
};
use futures::FutureExt;

use crate::feeds::{
    course::{Course, Source},
    pursuit::Pursuer,
    server::Server,
};

pub type Output = Rc<Conveyor<VersionedMutations>>;

#[derive(Clone)]
pub struct Scout {
    pub pursuer: Pursuer,
    pub replaced: Promise<()>,
    pub source: Source,
    pub server: Rc<Server>,
    pub output: Output,
    pub heard: Rc<RefCell<Option<ChangeFeedStreamReply>>>,
}

impl Scout {
    fn course(&self) -> &Course {
        &self.pursuer.0.course
    }

    fn with<T>(&self, look: impl FnOnce(&ChangeFeedStreamReply) -> T) -> Option<T> {
        self.heard.borrow().as_ref().map(look)
    }

    fn batch_at(&self, position: usize) -> Option<VersionedMutations> {
        self.with(|reply| reply.mutations.get(position).cloned())
            .flatten()
    }
}

impl Hosted for Scout {
    type Host = Native;

    fn host(&self) -> &Native {
        self.pursuer.host()
    }
}

impl Part for Scout {
    fn hear(&self) -> Operation<()> {
        let (source, heard) = (self.source.clone(), self.heard.clone());
        async move {
            heard.replace(Some(source.next().await?));
            Ok(())
        }
        .boxed_local()
    }

    fn arrival(&self) -> Arrival {
        let arrival = self.with(|reply| {
            let (first, last) = (reply.mutations.first(), reply.mutations.last());
            Arrival {
                reply: Reply {
                    batches: reply.mutations.len(),
                    first_mutations: first.map_or(0, |batch| batch.mutations.len()),
                    first: first.map_or(Version::NONE, |batch| batch.version),
                },
                last: last.map_or(Version::NONE, |batch| batch.version),
                least_of_server: reply.minimum_stream_version,
                is_latest: reply.at_latest_version == Flag::On,
            }
        });
        arrival.unwrap_or(Arrival {
            reply: Reply {
                batches: 0,
                first_mutations: 0,
                first: Version::NONE,
            },
            last: Version::NONE,
            least_of_server: Version::NONE,
            is_latest: false,
        })
    }

    fn adopt(&self) {
        let seen = self.with(|reply| {
            let last = reply.mutations.last();
            (last.map(|batch| batch.version), reply.popped_version)
        });
        let (last, popped) = seen.unwrap_or((None, Version::NONE));
        self.course().note_seen(last.unwrap_or(Version::NONE));
        self.course().note_popped(popped);
    }

    fn is_quiet(&self) -> bool {
        self.source.is_empty()
    }

    fn is_consumed(&self) -> bool {
        self.output.is_empty()
    }

    fn consumed(&self) -> Operation<()> {
        self.output.emptied().boxed_local()
    }

    fn wish(&self, version: Version) {
        let servers = self.course().servers();
        servers
            .iter()
            .take_while(|_| self.is_current())
            .for_each(|server| server.wish(version));
    }

    fn batch(&self, position: usize) -> Head {
        let batch = self.batch_at(position);
        batch.map_or(
            Head {
                version: Version::NONE,
                mutations: 0,
            },
            |batch| Head {
                version: batch.version,
                mutations: batch.mutations.len(),
            },
        )
    }

    fn pass_on(&self, position: usize) {
        let batch = self.batch_at(position);
        batch.into_iter().for_each(|batch| self.output.put(batch));
    }

    fn pass_empty(&self) -> Version {
        let version = self.server.version();
        self.output.put(VersionedMutations {
            mutations: Vec::new(),
            version,
            known_committed: Version::NONE,
        });
        version
    }

    fn end(&self, fault: Fault) {
        self.output.end(fault);
    }

    fn is_current(&self) -> bool {
        !self.replaced.is_settled()
    }

    fn catch_up(&self) {
        let behind = &self.course().behind;
        behind.set(behind.get().saturating_sub(1));
    }

    fn server_version(&self) -> Version {
        self.server.version()
    }

    fn server_reaches(&self, version: Version) -> Operation<()> {
        self.server.reaches(version).boxed_local()
    }

    fn raise_server(&self, version: Version) {
        self.server.raise(version);
    }
}
