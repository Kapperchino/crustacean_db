use std::rc::Rc;

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_native_client::feed::{
    route::Follower,
    upkeep::{Pace, Patience, keep_pace},
};
use crustacean_native_network::{service::Interface, station::Native};
use crustacean_runtime::{
    host::{Host, Hosted, Operation},
    notified::Notified,
    promise::Promised,
    shared::Shared,
};
use crustacean_wire::interface::feeds::ChangeFeedVersionUpdateRequest;
use futures::{FutureExt, future::pending};

use crate::{atlas::channel::FEED_VERSION, tuning::Tuning};

struct Levels {
    version: Notified<Version>,
    desired: Notified<Version>,
}

#[derive(Clone)]
struct Updates {
    interface: Rc<Interface>,
    levels: Rc<Levels>,
}

impl Hosted for Updates {
    type Host = Native;

    fn host(&self) -> &Native {
        self.interface.network().station()
    }
}

impl Pace for Updates {
    fn version(&self) -> Version {
        self.levels.version.get()
    }

    fn desired(&self) -> Version {
        self.levels.desired.get()
    }

    fn reaches(&self, version: Version) -> Operation<()> {
        self.levels.version.at_least(version).boxed_local()
    }

    fn desires(&self, version: Version) -> Operation<()> {
        self.levels.desired.at_least(version).boxed_local()
    }

    fn ask(&self, version: Version) -> Operation<i64> {
        let interface = self.interface.clone();
        async move {
            let request = |reply| ChangeFeedVersionUpdateRequest {
                minimum_version: version,
                reply,
            };
            match interface.insist(FEED_VERSION, request).await {
                Err(fault) if fault.code == ErrorCode::BROKEN_PROMISE => pending().await,
                answered => answered.map(|answered| answered.answer.version.0),
            }
        }
        .boxed_local()
    }

    fn advance(&self, version: Version) {
        self.levels.version.set(version);
    }
}

pub struct Server {
    created: f64,
    levels: Rc<Levels>,
    _updates: Shared<()>,
}

impl Server {
    pub fn open(interface: &Rc<Interface>, tuning: &Tuning) -> Self {
        let patience = Patience {
            batch: tuning.feeds.quiet_batch,
            rest: tuning.retry_delay,
        };
        let levels = Rc::new(Levels {
            version: Notified::new(Version(0)),
            desired: Notified::new(Version(0)),
        });
        let updates = Updates {
            interface: interface.clone(),
            levels: levels.clone(),
        };
        Self {
            created: updates.host().now(),
            levels,
            _updates: Shared::launch(async move { keep_pace(updates, patience).await.map(|_| ()) }),
        }
    }

    pub fn version(&self) -> Version {
        self.levels.version.get()
    }

    pub fn follower(&self) -> Follower {
        Follower {
            created: self.created,
            version: self.version(),
        }
    }

    pub fn raise(&self, version: Version) {
        self.levels.version.set(version);
    }

    pub fn reaches(&self, version: Version) -> Promised<()> {
        self.levels.version.at_least(version)
    }

    pub fn wish(&self, version: Version) {
        if version > self.levels.desired.get() {
            self.levels.desired.set(version);
        }
    }
}
