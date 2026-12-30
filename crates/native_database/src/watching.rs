use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::Dialect;
use crustacean_balancing::team::Delivery;
use crustacean_core::version::Version;
use crustacean_native_client::{
    chart::{Located, Side},
    reaching::{Reaching, reach},
    transacting::{Vigil, keep_vigil},
    watch::Watched,
    watch_book::{Place, Request, Watcher},
    watching::{Watching, watch},
};
use crustacean_native_network::station::Native;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Hosted, Operation},
    promise::Promise,
    shared::Shared,
};
use crustacean_wire::interface::{
    proxy::{GetReadVersionReply, GetReadVersionRequest},
    storage::WatchValueRequest,
};
use futures::{FutureExt, TryFutureExt, future::pending};

use crate::{
    atlas::{Keepers, channel},
    circle::Council,
    database::{NativeDatabase, WatchSeat},
    locating::{Bearing, keepers_of_key},
    message::NO_SPAN,
    proxies::{Generation, grv},
    tenant::{Domain, NativeTenant, domain_of},
    trail::Trail,
    transaction::NativeTransaction,
    versions::{Terms, Urgency},
};

struct Reached {
    database: NativeDatabase,
    reply: RefCell<Option<Rc<GetReadVersionReply>>>,
}

#[derive(Clone)]
struct Progress(Rc<Reached>);

impl Hosted for Progress {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.database.host()
    }
}

impl Reaching for Progress {
    fn proxies_changed(&self) -> Operation<()> {
        self.0.database.proxies_changed().boxed_local()
    }

    fn ask(&self) -> Operation<()> {
        let reached = self.0.clone();
        async move {
            let proxies = match reached.database.proxies(Generation::Regular) {
                Some(proxies) => proxies,
                None => pending().await,
            };
            let terms = Terms::new(Urgency::Immediate, Generation::Regular, 0);
            let request = move |reply| GetReadVersionRequest {
                transaction_count: 0,
                flags: terms.flags(),
                tags: Vec::new(),
                debug_id: None,
                reply,
                span: NO_SPAN,
                max_version: Version::NONE,
            };
            let delivery = Delivery::AtLeastOnce;
            let asked = proxies.grv.ask(grv::READ_VERSION, delivery, request);
            reached.reply.replace(Some(asked.await?));
            Ok(())
        }
        .boxed_local()
    }

    fn accept(&self) -> Version {
        let reply = self.0.reply.borrow();
        reply.as_ref().map_or(Version::NONE, |reply| {
            self.0.database.note_middle_shard(reply.mid_shard_size);
            reply.version
        })
    }

    fn complain(&self, fault: Fault) {
        let failed = Event::new(Severity::Error, c"WaitForCommittedVersionError");
        self.report(failed.unnamed().because(fault));
    }
}

async fn committed(database: NativeDatabase, wanted: Version) -> Result<Version, Fault> {
    let tuning = *database.tuning();
    let progress = Progress(Rc::new(Reached {
        database,
        reply: RefCell::default(),
    }));
    reach(
        progress.clone(),
        wanted,
        tuning.wrong_shard_rest(),
        tuning.version_retry,
    )
    .await?;
    Ok(progress.accept())
}

struct Lookout {
    sentinel: Sentinel,
    keepers: RefCell<Option<Located<Keepers>>>,
    found: RefCell<Version>,
}

#[derive(Clone)]
struct WatchDesk(Rc<Lookout>);

impl Hosted for WatchDesk {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.sentinel.database.host()
    }
}

impl Watching for WatchDesk {
    fn locate(&self) -> Operation<()> {
        let lookout = self.0.clone();
        async move {
            let Sentinel {
                database,
                key,
                version,
                domain,
                ..
            } = &lookout.sentinel;
            let bearing = Bearing {
                channel: channel::WATCH,
                version: *version,
                generation: Generation::Regular,
                domain: domain.clone(),
                trail: Trail::default(),
            };
            let located = keepers_of_key(database, key, Side::Containing, bearing).await?;
            lookout.keepers.replace(Some(located));
            Ok(())
        }
        .boxed_local()
    }

    fn begin(&self) {}

    fn ask(&self, version: Version) -> Operation<i64> {
        let Sentinel {
            key, value, domain, ..
        } = self.0.sentinel.clone();
        let keepers = self.0.keepers.borrow().clone();
        async move {
            let Keepers(circle) = keepers.ok_or(Fault::INTERNAL)?.place;
            let council = Council::new(circle, channel::WATCH, move |reply| WatchValueRequest {
                key: key.clone(),
                value: value.clone(),
                version,
                tags: None,
                debug_id: None,
                reply,
                span: NO_SPAN,
                tenant: domain.info(),
            });
            let reply = council.balanced(None).await?;
            Ok(reply.version.0)
        }
        .boxed_local()
    }

    fn cluster_changed(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn answered(&self) {}

    fn committed(&self, version: Version) -> Operation<i64> {
        let reached = committed(self.0.sentinel.database.clone(), version);
        reached.map_ok(|version| version.0).boxed_local()
    }

    fn forget(&self) {
        let Sentinel {
            database,
            key,
            domain,
            ..
        } = &self.0.sentinel;
        let atlas = database.atlas();
        atlas.forget(&domain.key(key), Side::Containing);
    }

    fn explain(&self, _: Fault) {}

    fn settle(&self, version: Version) {
        self.0.found.replace(version);
    }
}

#[derive(Clone)]
pub struct Sentinel {
    pub database: NativeDatabase,
    pub key: Bytes,
    pub value: Option<Bytes>,
    pub version: Version,
    pub tenant: Option<NativeTenant>,
    pub domain: Domain,
}

impl Watcher for Sentinel {
    type Transaction = NativeTransaction;

    fn listen(&self) -> Operation<i64> {
        let desk = WatchDesk(Rc::new(Lookout {
            sentinel: self.clone(),
            keepers: RefCell::default(),
            found: RefCell::default(),
        }));
        let (version, rests) = (self.version, self.database.tuning().watch_rests());
        async move {
            watch(desk.clone(), version, rests).await?;
            let found = desk.0.found.borrow();
            Ok(found.0)
        }
        .boxed_local()
    }

    fn compare(&self) -> NativeTransaction {
        let tenant = self.tenant.clone();
        NativeTransaction::begin_in(&self.database, Dialect::Native, tenant)
    }

    fn tenant_of(&self, _: &NativeTransaction) -> i64 {
        self.domain.id()
    }
}

impl Sentinel {
    async fn stand(self) -> Result<(), Fault> {
        let request = Request {
            place: Place {
                tenant: self.domain.id(),
                key: self.key.clone(),
            },
            watched: Watched {
                value: self.value.clone(),
                version: self.version.0,
            },
            watcher: self.clone(),
        };
        self.database.watches().clone().watch(request).await
    }
}

struct Post {
    database: NativeDatabase,
    key: Bytes,
    value: Option<Bytes>,
    tenant: Option<NativeTenant>,
    overwritten: Promise<()>,
    armed: Promise<()>,
    standing: RefCell<Option<Shared<()>>>,
    seat: RefCell<Option<WatchSeat>>,
}

#[derive(Clone)]
pub struct Watch(Rc<Post>);

impl Watch {
    pub fn new(
        database: &NativeDatabase,
        tenant: Option<NativeTenant>,
        key: Bytes,
        value: Option<Bytes>,
    ) -> Result<Self, Fault> {
        Ok(Self(Rc::new(Post {
            seat: RefCell::new(Some(database.take_watch_seat()?)),
            database: database.clone(),
            key,
            value,
            tenant,
            overwritten: Promise::default(),
            armed: Promise::default(),
            standing: RefCell::default(),
        })))
    }

    pub fn arm(&self, version: Version) {
        let post = self.0.clone();
        let standing = async move {
            let domain = domain_of(post.tenant.as_ref()).await?;
            let sentinel = Sentinel {
                database: post.database.clone(),
                key: post.key.clone(),
                value: post.value.clone(),
                version,
                tenant: post.tenant.clone(),
                domain,
            };
            drop(post);
            sentinel.stand().await
        };
        self.0.standing.replace(Some(Shared::launch(standing)));
        self.0.armed.settle(Ok(()));
    }

    pub fn abandon(&self, fault: Fault) {
        self.0.overwritten.settle(Err(fault));
    }

    pub async fn keep(self) -> Result<(), Fault> {
        keep_vigil(self).await
    }
}

impl Hosted for Watch {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.database.host()
    }
}

impl Vigil for Watch {
    fn overwritten(&self) -> Operation<()> {
        self.0.overwritten.promised().boxed_local()
    }

    fn armed(&self) -> Operation<()> {
        self.0.armed.promised().boxed_local()
    }

    fn tenant(&self) -> Operation<()> {
        let tenant = self.0.tenant.clone();
        async move { domain_of(tenant.as_ref()).await.map(drop) }.boxed_local()
    }

    fn fired(&self) -> Operation<()> {
        let standing = self.0.standing.borrow().clone();
        async move {
            match standing {
                Some(standing) => standing.promised().await,
                None => pending().await,
            }
        }
        .boxed_local()
    }

    fn cluster_changed(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn restart(&self) {}

    fn let_go(&self) {
        self.0.seat.take();
        self.0.standing.take();
    }
}
