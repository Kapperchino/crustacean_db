use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_core::{address::Address, error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    promise::Promised,
};
use crustacean_storage_server::{
    clock::admit_any_age,
    feed_change::Standing,
    feed_copy::{Custody, Extent},
    feed_requests::{Described, Overlap, Poppable, Popping, VersionUpdate, Watch},
    feed_survey::Existence,
    replies::Audience,
};
use crustacean_wire::{
    interface::{
        common::Void,
        feeds::{
            ChangeFeedPopRequest, ChangeFeedVersionUpdateReply, ChangeFeedVersionUpdateRequest,
            OverlappingChangeFeed, OverlappingChangeFeedsReply, OverlappingChangeFeedsRequest,
        },
    },
    uid::Uid,
};
use futures::FutureExt;

use super::{feed_store::Feed, ledger::Count, server::Server};

pub const FIRST: Version = Version(0);

pub fn existence(standing: Standing) -> Existence {
    match standing {
        Standing::Destroyed => Existence::Destroyed,
        Standing::Present | Standing::Removing => Existence::Alive,
    }
}

type Giving<T> = Box<dyn FnOnce(Result<T, ErrorCode>)>;

struct Once<T>(RefCell<Option<Giving<T>>>);

impl<T> Once<T> {
    fn new(reply: impl FnOnce(Result<T, ErrorCode>) + 'static) -> Self {
        Self(RefCell::new(Some(Box::new(reply))))
    }

    fn give(&self, answer: Result<T, ErrorCode>) {
        let waiting = self.0.borrow_mut().take();
        if let Some(waiting) = waiting {
            waiting(answer);
        }
    }

    fn refuse(&self, fault: &Fault) -> Result<(), Fault> {
        match Audience::from(fault.code) {
            Audience::Client => {
                self.give(Err(fault.code));
                Ok(())
            }
            Audience::Server => Err(*fault),
        }
    }
}

pub struct Overlapping<H: Host> {
    server: Rc<Server<H>>,
    request: OverlappingChangeFeedsRequest,
    reply: Once<OverlappingChangeFeedsReply>,
    feeds: RefCell<Vec<Rc<Feed<H>>>>,
    listed: RefCell<BTreeMap<Bytes, OverlappingChangeFeed>>,
    prepared: RefCell<Option<OverlappingChangeFeedsReply>>,
}

impl<H: Host> Overlapping<H> {
    pub fn new(
        server: Rc<Server<H>>,
        request: OverlappingChangeFeedsRequest,
        reply: impl FnOnce(Result<OverlappingChangeFeedsReply, ErrorCode>) + 'static,
    ) -> Self {
        Self {
            server,
            request,
            reply: Once::new(reply),
            feeds: RefCell::default(),
            listed: RefCell::default(),
            prepared: RefCell::default(),
        }
    }
}

impl<H: Host> Overlap for Overlapping<H> {
    type Host = H;

    fn host(&self) -> &H {
        &self.server.state.host
    }

    fn wanted(&self) -> Version {
        self.request.minimum_version
    }

    fn available(&self, version: Version) -> Operation<()> {
        let server = self.server.clone();
        async move { admit_any_age(server.as_ref(), version).await.map(drop) }.boxed_local()
    }

    fn check(&self) -> Result<(), Fault> {
        let state = &self.server.state;
        match state.ground.is_readable(&self.request.range) {
            true => {
                self.feeds.replace(state.feeds.within(&self.request.range));
                Ok(())
            }
            false => Err(Fault::genuine(ErrorCode::WRONG_SHARD_SERVER)),
        }
    }

    fn feed(&self, index: usize) -> Option<Described> {
        let feeds = self.feeds.borrow();
        feeds.get(index).map(|feed| Described {
            created: feed.created,
            stopped: feed.stopped(),
            described: feed.described(),
            custody: feed.custody(),
            existence: existence(feed.standing()),
        })
    }

    fn list(&self, index: usize, stopped: Version) {
        let feed = self.feeds.borrow()[index].clone();
        let listed = OverlappingChangeFeed {
            feed: feed.id.clone(),
            range: feed.range.clone(),
            empty_version: feed.emptied(),
            stop_version: stopped,
            metadata_version: feed.described(),
        };
        self.listed.borrow_mut().insert(feed.id.clone(), listed);
    }

    fn prepare(&self) {
        self.prepared.replace(Some(OverlappingChangeFeedsReply {
            feeds: self.listed.take().into_values().collect(),
            metadata_version: self.server.state.versions.current.get(),
        }));
    }

    fn safe(&self) -> Version {
        self.server.state.versions.desired.get()
    }

    fn made_safe(&self, version: Version) -> Operation<()> {
        let desired = &self.server.state.versions.desired;
        desired.at_least(version).boxed_local()
    }

    fn send(&self) {
        let prepared = self.prepared.take();
        prepared
            .into_iter()
            .for_each(|prepared| self.reply.give(Ok(prepared)));
    }

    fn reply_error(&self, fault: &Fault) -> Result<(), Fault> {
        self.reply.refuse(fault)
    }
}

pub struct Pop<H: Host> {
    server: Rc<Server<H>>,
    request: ChangeFeedPopRequest,
    reply: Once<Void>,
    feed: RefCell<Option<Rc<Feed<H>>>>,
}

impl<H: Host> Pop<H> {
    pub fn new(
        server: Rc<Server<H>>,
        request: ChangeFeedPopRequest,
        reply: impl FnOnce(Result<Void, ErrorCode>) + 'static,
    ) -> Self {
        Self {
            server,
            request,
            reply: Once::new(reply),
            feed: RefCell::default(),
        }
    }

    fn popped(&self) -> Rc<Feed<H>> {
        let feed = self.feed.borrow();
        feed.clone().expect("the popped feed was found")
    }
}

impl<H: Host> Popping for Pop<H> {
    type Host = H;

    fn host(&self) -> &H {
        &self.server.state.host
    }

    fn version(&self) -> Version {
        self.request.version
    }

    fn reached(&self, version: Version) -> Operation<()> {
        let current = &self.server.state.versions.current;
        current.at_least(version).boxed_local()
    }

    fn check(&self) -> Result<(), Fault> {
        let ground = &self.server.state.ground;
        match ground.is_readable(&self.request.range) {
            true => Ok(()),
            false => Err(Fault::genuine(ErrorCode::WRONG_SHARD_SERVER)),
        }
    }

    fn feed(&self) -> Option<Poppable> {
        let found = self.server.state.feeds.find(&self.request.feed);
        self.feed.replace(found.clone());
        found.map(|feed| Poppable {
            emptied: feed.emptied(),
            stored: feed.progress().stored,
            existence: existence(feed.standing()),
        })
    }

    fn report(&self) {
        let request = &self.request;
        self.host().report(
            Event::new(Severity::Debug, c"ChangeFeedPopQuery")
                .detail(c"FeedID", &request.feed)
                .detail(c"Version", request.version.0)
                .detail(c"SSVersion", self.server.state.versions.current.get().0)
                .detail(c"Range", &request.range),
        );
    }

    fn pop(&self) {
        self.popped().empty(self.request.version.previous());
    }

    fn record(&self) -> Version {
        self.server.state.record_feed(&self.popped())
    }

    fn clear_stored(&self) {
        let extent = Extent {
            begin: FIRST,
            end: self.request.version,
        };
        let latest = self.server.state.vault.memory.latest();
        self.server
            .state
            .clear_feed(latest, &self.request.feed, extent);
    }

    fn forget_stored(&self) {
        self.popped().forget_stored();
    }

    fn made_durable(&self, version: Version) -> Operation<()> {
        let durable = &self.server.state.versions.durable;
        durable.at_least(version).boxed_local()
    }

    fn send(&self) {
        self.reply.give(Ok(Void {}));
    }

    fn fail(&self, fault: &Fault) {
        self.reply.give(Err(fault.code));
    }
}

pub struct Update<H: Host> {
    server: Rc<Server<H>>,
    request: ChangeFeedVersionUpdateRequest,
    client: Address,
    reply: Once<ChangeFeedVersionUpdateReply>,
}

impl<H: Host> Update<H> {
    pub fn new(
        server: Rc<Server<H>>,
        request: ChangeFeedVersionUpdateRequest,
        client: Address,
        reply: impl FnOnce(Result<ChangeFeedVersionUpdateReply, ErrorCode>) + 'static,
    ) -> Self {
        Self {
            server,
            request,
            client,
            reply: Once::new(reply),
        }
    }
}

impl<H: Host> VersionUpdate for Update<H> {
    type Host = H;

    fn host(&self) -> &H {
        &self.server.state.host
    }

    fn count(&self) {
        let ledger = &self.server.state.vault.ledger;
        ledger.count(Count::FeedVersionQueries);
    }

    fn reached(&self) -> Operation<()> {
        let current = &self.server.state.versions.current;
        current.at_least(self.request.minimum_version).boxed_local()
    }

    fn send(&self) {
        let state = &self.server.state;
        let current = state.versions.current.get();
        let version = state.audiences.slowest(self.client, current);
        self.reply
            .give(Ok(ChangeFeedVersionUpdateReply { version }));
    }
}

#[derive(Clone)]
pub struct Followed {
    pub feed: Bytes,
    pub range: KeyRange,
    pub stream: Uid,
}

pub struct Departure<H: Host> {
    server: Rc<Server<H>>,
    followed: Followed,
    fail: Rc<dyn Fn(ErrorCode)>,
    moved: RefCell<Option<Promised<()>>>,
}

impl<H: Host> Departure<H> {
    pub fn new(server: Rc<Server<H>>, followed: Followed, fail: Rc<dyn Fn(ErrorCode)>) -> Self {
        Self {
            server,
            followed,
            fail,
            moved: RefCell::default(),
        }
    }

    fn feed(&self) -> Option<Rc<Feed<H>>> {
        self.server.state.feeds.find(&self.followed.feed)
    }
}

impl<H: Host> Watch for Departure<H> {
    fn start(&self) -> bool {
        let Followed { range, stream, .. } = &self.followed;
        let feed = self.feed().filter(|feed| feed.custody() == Custody::Kept);
        self.moved
            .replace(feed.map(|feed| feed.on_move(range, *stream)));
        self.moved.borrow().is_some()
    }

    fn moved(&self) -> Operation<()> {
        let moved = self.moved.borrow().clone();
        moved.expect("a watched feed was found").boxed_local()
    }

    fn stop(&self) {
        let Followed { range, stream, .. } = &self.followed;
        let feed = self.feed();
        feed.into_iter()
            .for_each(|feed| feed.ignore_moves(range, *stream));
    }

    fn fail(&self, code: ErrorCode) {
        (self.fail)(code);
    }
}
