use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_native_client::{
    chart::{Direction, Located},
    feed::pop::{Popping, pop},
};
use crustacean_native_network::station::Native;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_transport::station::Availability;
use crustacean_wire::interface::feeds::ChangeFeedPopRequest;
use futures::{FutureExt, future::try_join_all};

use crate::{
    atlas::{Keepers, channel::FEED_POP},
    database::NativeDatabase,
    feeds::registry::{note_popped, range_of},
    locating::{Bearing, keepers_of_range},
    message::LATEST,
    proxies::Generation,
    tenant::Domain,
    trail::Trail,
};

const FEW_PLACES: i32 = 3;

struct Errand {
    database: NativeDatabase,
    id: Bytes,
    version: Version,
    keys: RefCell<Option<KeyRange>>,
    places: RefCell<Vec<Located<Keepers>>>,
}

#[derive(Clone)]
struct Popper(Rc<Errand>);

impl Errand {
    fn keys(&self) -> Result<KeyRange, Fault> {
        self.keys.borrow().clone().ok_or(Fault::INTERNAL)
    }

    async fn ask_everyone(&self) -> Result<(), Fault> {
        let places = self.places.borrow().clone();
        let everyone = places.iter().flat_map(|located| {
            let members = located.place.0.members().iter();
            members.map(move |member| (member.interface.clone(), located))
        });
        let requests = everyone.map(|(interface, located)| async move {
            let range = KeyRange::new(located.begin.clone(), located.end.clone());
            let range = range.map_err(Fault::genuine)?;
            let request = |reply| ChangeFeedPopRequest {
                feed: self.id.clone(),
                version: self.version,
                range: range.clone(),
                reply,
            };
            interface.insist(FEED_POP, request).await
        });
        try_join_all(requests).await.map(drop)
    }
}

impl Hosted for Popper {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.database.host()
    }
}

impl Popping for Popper {
    fn pop_cached(&self) {}

    fn find_range(&self) -> Operation<()> {
        let errand = self.0.clone();
        async move {
            let range = range_of(&errand.database, &errand.id, Version(0)).await?;
            errand.keys.replace(Some(range));
            Ok(())
        }
        .boxed_local()
    }

    fn locate(&self) -> Operation<i64> {
        let errand = self.0.clone();
        let bearing = Bearing {
            channel: FEED_POP,
            version: LATEST,
            generation: Generation::Regular,
            domain: Domain::default(),
            trail: Trail::default(),
        };
        async move {
            let keys = errand.keys()?;
            let (begin, end) = (keys.begin(), keys.end());
            let forward = Direction::Forward;
            let places =
                keepers_of_range(&errand.database, begin, end, forward, FEW_PLACES, bearing)
                    .await?;
            let count = places.len();
            errand.places.replace(places);
            Ok(count as i64)
        }
        .boxed_local()
    }

    fn is_everyone_reachable(&self) -> bool {
        self.0.places.borrow().iter().all(|located| {
            let circle = &located.place.0;
            let mut members = 0..circle.members().len();
            members.all(|member| circle.availability(member, FEED_POP) == Availability::Available)
        })
    }

    fn ask(&self) -> Operation<()> {
        let errand = self.0.clone();
        async move { errand.ask_everyone().await }.boxed_local()
    }

    fn pop_by_transaction(&self) -> Operation<()> {
        let errand = self.0.clone();
        async move { note_popped(&errand.database, &errand.id, errand.version).await }.boxed_local()
    }

    fn forget(&self) {
        let database = &self.0.database;
        database.feeds().forget(&self.0.id);
        let keys = self.0.keys.borrow();
        keys.iter()
            .for_each(|keys| database.atlas().forget_between(keys.begin(), keys.end()));
    }
}

pub async fn popped(database: NativeDatabase, id: Bytes, version: Version) -> Result<(), Fault> {
    let patience = database.tuning().feeds.pop_patience;
    let popper = Popper(Rc::new(Errand {
        database,
        id,
        version,
        keys: RefCell::default(),
        places: RefCell::default(),
    }));
    pop(popper, patience).await
}
