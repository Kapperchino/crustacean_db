use std::rc::Rc;

use crustacean_core::{address::Address, error::ErrorCode, key::KeyRange, version::Version};
use crustacean_native_database::{database::NativeDatabase, holdings::shards};
use crustacean_native_network::service::{Asked, Outflow, Remote};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_storage_server::{
    feed_read::Place,
    feed_requests::{list_overlapping, pop_feed, update_version, watch_moves},
    feed_stream::stream_feed,
    pace::Verdict,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        feeds::{
            ChangeFeedStreamReply, ChangeFeedStreamRequest, OverlappingChangeFeed,
            OverlappingChangeFeedsReply, OverlappingChangeFeedsRequest,
        },
        storage::StorageServerInterface,
    },
    reply::Request,
};
use futures::{FutureExt, future::select};

use crate::voice::Voice;

use super::{
    desks::Desks,
    feed_service::{Departure, Overlapping, Pop, Update},
    feed_store::Entry,
    feed_streams::{Outlet, STREAM_BYTES, Shipment, Subscriber, followed},
    server::Server,
};

const RETRY: f64 = 0.1;

#[derive(Clone, Debug, PartialEq)]
struct Surveyed {
    range: KeyRange,
    version: Version,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Listing {
    pub feeds: Vec<OverlappingChangeFeed>,
    surveyed: Vec<Surveyed>,
}

impl Listing {
    pub fn version_of(&self, range: &KeyRange) -> Version {
        let surveyed = self.surveyed.iter();
        let touching = surveyed.filter(|surveyed| surveyed.range.intersects(range));
        let versions = touching.map(|surveyed| surveyed.version);
        versions.max().unwrap_or(Version::NONE)
    }

    fn add(&mut self, range: KeyRange, reply: OverlappingChangeFeedsReply) {
        self.surveyed.push(Surveyed {
            range,
            version: reply.metadata_version,
        });
        reply.feeds.into_iter().for_each(|entry| {
            let known = self.feeds.iter_mut().find(|known| known.feed == entry.feed);
            match known {
                Some(known) if known.metadata_version < entry.metadata_version => *known = entry,
                Some(_) => {}
                None => self.feeds.push(entry),
            }
        });
    }
}

async fn told(
    database: &NativeDatabase,
    servers: &[StorageServerInterface],
    range: &KeyRange,
    version: Version,
) -> Option<OverlappingChangeFeedsReply> {
    let mut told = None;
    let mut untried = servers.iter();
    while let (None, Some(server)) = (&told, untried.next()) {
        let network = database.network();
        let place = network.station().place(&server.overlapping_change_feeds());
        let remote: Remote<OverlappingChangeFeedsRequest> = Remote::at(network, place);
        let asked = remote.ask(|reply| OverlappingChangeFeedsRequest {
            range: range.clone(),
            minimum_version: version,
            reply,
        });
        told = asked.await.ok();
    }
    told
}

async fn survey(
    database: &NativeDatabase,
    range: &KeyRange,
    version: Version,
) -> Result<Option<Listing>, Fault> {
    let found = shards(database.clone(), range.clone()).await?;
    let mut listing = Some(Listing::default());
    let mut unseen = found.into_iter();
    while let (Some(list), Some(shard)) = (&mut listing, unseen.next()) {
        let part = range.since(shard.range.begin()).until(shard.range.end());
        match told(database, &shard.servers, &part, version).await {
            Some(reply) => list.add(shard.range, reply),
            None => listing = None,
        }
    }
    Ok(listing)
}

pub async fn listed(
    database: &NativeDatabase,
    range: &KeyRange,
    version: Version,
) -> Result<Listing, Fault> {
    let mut listing = survey(database, range, version).await?;
    while listing.is_none() {
        database.atlas().forget_between(range.begin(), range.end());
        let host = database.host();
        host.pause(RETRY, Priority::DEFAULT_DELAY).await?;
        listing = survey(database, range, version).await?;
    }
    listing.ok_or_else(|| Fault::violated("the feeds were listed"))
}

struct Course {
    outflow: Rc<Outflow<ChangeFeedStreamReply>>,
    client: Address,
}

impl Outlet for Course {
    fn client(&self) -> Address {
        self.client
    }

    fn ready(&self) -> Operation<()> {
        let outflow = self.outflow.clone();
        async move { outflow.ready().await }.boxed_local()
    }

    fn send(&self, shipment: Shipment) -> Result<(), Fault> {
        let entries = shipment.entries.into_iter();
        let mutations = entries.map(Entry::sealed).collect();
        self.outflow.send(|consignment| ChangeFeedStreamReply {
            acknowledge: consignment.acknowledge,
            sequence: consignment.sequence,
            mutations,
            at_latest_version: match shipment.place {
                Place::Latest => Flag::On,
                Place::Behind => Flag::Off,
            },
            minimum_stream_version: shipment.slowest,
            popped_version: shipment.popped,
        })
    }

    fn end(&self, code: ErrorCode) {
        self.outflow.end(code);
    }
}

fn room(asked: i32) -> i64 {
    match i64::from(asked) {
        ..=0 => STREAM_BYTES,
        asked => asked.min(STREAM_BYTES),
    }
}

async fn stream(
    server: Rc<Server<Voice>>,
    request: Rc<ChangeFeedStreamRequest>,
    course: Rc<Course>,
) -> Result<(), Fault> {
    let failing = course.clone();
    let fail = Rc::new(move |code| failing.end(code));
    let left = Departure::new(server.clone(), followed(&request), fail);
    let streaming = stream_feed(Subscriber::new(server, request, course));
    let leaving = watch_moves(left);
    select(streaming.boxed_local(), leaving.boxed_local())
        .await
        .factor_first()
        .0
}

fn admitted<Q: Request>(server: &Server<Voice>, asked: Asked<Q>) -> Option<Asked<Q>> {
    match server.judge_read() {
        Verdict::Serve => Some(asked),
        Verdict::Refuse => {
            asked.caller.answer(Err(ErrorCode::SERVER_OVERLOADED));
            None
        }
    }
}

pub fn serve(server: &Rc<Server<Voice>>, desks: &Rc<Desks>) {
    let crew = &server.state.crew;
    let (asked, serving) = (desks.clone(), server.clone());
    crew.rely_on(async move {
        loop {
            let Asked { request, caller } = asked.feed_streams.next().await?;
            let client = caller.place().map(|place| place.contact.primary);
            let outflow = Outflow::open(caller, room(request.reply_buffer_size));
            let course = client.zip(outflow).map(|(client, outflow)| Course {
                outflow: Rc::new(outflow),
                client,
            });
            course.into_iter().for_each(|course| {
                let request = Rc::new(request.clone());
                let served = stream(serving.clone(), request, Rc::new(course));
                serving.state.crew.rely_on(served);
            });
        }
    });
    let (asked, serving) = (desks.clone(), server.clone());
    crew.rely_on(async move {
        loop {
            let next = admitted(&serving, asked.feeds.next().await?);
            next.into_iter().for_each(|Asked { request, caller }| {
                let reply = |outcome| caller.answer(outcome);
                let listing = Overlapping::new(serving.clone(), request, reply);
                serving.state.crew.rely_on(list_overlapping(listing));
            });
        }
    });
    let (asked, serving) = (desks.clone(), server.clone());
    crew.rely_on(async move {
        loop {
            let next = admitted(&serving, asked.feed_pops.next().await?);
            next.into_iter().for_each(|Asked { request, caller }| {
                let reply = |outcome| caller.answer(outcome);
                let popping = Pop::new(serving.clone(), request, reply);
                serving.state.crew.rely_on(pop_feed(popping));
            });
        }
    });
    let (asked, serving) = (desks.clone(), server.clone());
    crew.rely_on(async move {
        loop {
            let next = admitted(&serving, asked.feed_versions.next().await?);
            next.into_iter().for_each(|Asked { request, caller }| {
                let client = caller.place().map(|place| place.contact.primary);
                let reply = |outcome| caller.answer(outcome);
                if let Some(client) = client {
                    let update = Update::new(serving.clone(), request, client, reply);
                    serving.state.crew.rely_on(update_version(update));
                }
            });
        }
    });
}
