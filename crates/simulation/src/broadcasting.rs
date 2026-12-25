use std::ffi::c_void;

use bytes::Bytes;
use crustacean_configuration::{
    broadcaster::{Broadcaster, Electorate, Feed},
    enrolment::{Readiness, Registration},
    follower::{Contents, Rollforward, Snapshot, Standing, Wanted},
    followers::{Errand, Followers, News, Party},
    mutation::{Changes, Mutation, Versioned},
    newsroom::{Client, Newsroom, Predecessors, Push, Subscription},
    paxos::Pace,
    simple::{Feat, Source},
};
use crustacean_coordination::{codec::Coded, identity::Identity};
use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation, promise::Promised};
use futures::future::ready;

use crate::{
    configuration::host_named,
    coordination::fresh_identity,
    flow::{Outcome, RawCompletion, RawOperation, Text, finished},
    host::FlowHost,
    identity::RawIdentity,
    memory::Items,
    message::asked,
};

#[repr(C)]
pub struct RawFollowers {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawParty {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawSource {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawClient {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawNewsroom {
    opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_followers_drop(followers: *mut RawFollowers);
    fn crustacean_followers_id(followers: *mut RawFollowers) -> RawIdentity;
    fn crustacean_followers_count(followers: *mut RawFollowers) -> usize;
    fn crustacean_followers_address(followers: *mut RawFollowers, member: usize) -> *mut c_void;
    fn crustacean_followers_standing(
        followers: *mut RawFollowers,
        member: usize,
    ) -> *mut RawOperation;
    fn crustacean_followers_roll_forward(
        followers: *mut RawFollowers,
        member: usize,
        request: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_followers_compact(
        followers: *mut RawFollowers,
        member: usize,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_followers_select(
        followers: *mut RawFollowers,
        members: Items<usize>,
        errand: Errand,
    ) -> *mut RawParty;

    fn crustacean_party_drop(party: *mut RawParty);
    fn crustacean_party_connect(party: *mut RawParty) -> *mut RawOperation;
    fn crustacean_party_assemble(party: *mut RawParty);
    fn crustacean_party_changes(party: *mut RawParty, seen: i64, until: i64) -> *mut RawOperation;
    fn crustacean_party_contents(party: *mut RawParty, until: i64) -> *mut RawOperation;

    fn crustacean_source_drop(source: *mut RawSource);
    fn crustacean_source_id(source: *mut RawSource) -> RawIdentity;
    fn crustacean_source_address(source: *mut RawSource) -> *mut c_void;
    fn crustacean_source_standing(source: *mut RawSource) -> *mut RawOperation;
    fn crustacean_source_compact(source: *mut RawSource, version: i64) -> *mut RawOperation;
    fn crustacean_source_changes(
        source: *mut RawSource,
        seen: i64,
        until: i64,
    ) -> *mut RawOperation;
    fn crustacean_source_contents(source: *mut RawSource, until: i64) -> *mut RawOperation;
    fn crustacean_source_count(source: *mut RawSource, feat: Feat);

    fn crustacean_client_drop(client: *mut RawClient);
    fn crustacean_client_address(client: *mut RawClient) -> *mut c_void;
    fn crustacean_client_registration(client: *mut RawClient) -> *mut RawOperation;
    fn crustacean_client_prepare(client: *mut RawClient, readiness: Items<u8>)
    -> *mut RawOperation;
    fn crustacean_client_replace(
        client: *mut RawClient,
        snapshot: Items<u8>,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_client_extend(
        client: *mut RawClient,
        changes: Items<u8>,
        latest: i64,
    ) -> *mut RawOperation;
    fn crustacean_client_death(client: *mut RawClient) -> *mut RawOperation;

    fn crustacean_newsroom_count(newsroom: *mut RawNewsroom, push: Push);
    fn crustacean_newsroom_previous(newsroom: *mut RawNewsroom) -> *mut RawOperation;
    fn crustacean_newsroom_followers(connection: Items<u8>) -> Outcome;
}

pub struct FlowFollowers {
    followers: *mut RawFollowers,
    host: FlowHost,
}

impl FlowFollowers {
    fn received(followers: *mut RawFollowers) -> Self {
        Self {
            host: host_named(unsafe { crustacean_followers_id(followers) }),
            followers,
        }
    }
}

impl Drop for FlowFollowers {
    fn drop(&mut self) {
        unsafe { crustacean_followers_drop(self.followers) };
    }
}

pub struct FlowParty(*mut RawParty);

impl Drop for FlowParty {
    fn drop(&mut self) {
        unsafe { crustacean_party_drop(self.0) };
    }
}

impl Party for FlowParty {
    fn changes(&self, wanted: Wanted) -> Operation<Changes> {
        let (seen, until) = (wanted.seen.0, wanted.until.0);
        asked(unsafe { crustacean_party_changes(self.0, seen, until) })
    }

    fn contents(&self, until: Version) -> Operation<Contents> {
        asked(unsafe { crustacean_party_contents(self.0, until.0) })
    }
}

impl Followers for FlowFollowers {
    type Host = FlowHost;
    type Party = FlowParty;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn count(&self) -> usize {
        unsafe { crustacean_followers_count(self.followers) }
    }

    fn address(&self, member: usize) -> Bytes {
        Text::received(unsafe { crustacean_followers_address(self.followers, member) })
            .to_vec()
            .into()
    }

    fn standing(&self, member: usize) -> Operation<Standing> {
        asked(unsafe { crustacean_followers_standing(self.followers, member) })
    }

    fn roll_forward(&self, member: usize, request: &Rollforward) -> Operation<()> {
        let request = request.encoded();
        let request = Items::from(request.as_slice());
        finished(unsafe { crustacean_followers_roll_forward(self.followers, member, request) })
    }

    fn compact(&self, member: usize, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_followers_compact(self.followers, member, version.0) })
    }

    fn gather(&self, readers: &[usize], errand: Errand) -> Operation<FlowParty> {
        let members = Items::from(readers);
        let party =
            FlowParty(unsafe { crustacean_followers_select(self.followers, members, errand) });
        let connected = finished(unsafe { crustacean_party_connect(party.0) });
        Box::pin(async move {
            connected.await?;
            unsafe { crustacean_party_assemble(party.0) };
            Ok(party)
        })
    }
}

pub struct FlowSource {
    source: *mut RawSource,
    host: FlowHost,
}

impl Drop for FlowSource {
    fn drop(&mut self) {
        unsafe { crustacean_source_drop(self.source) };
    }
}

impl Source for FlowSource {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn address(&self) -> Bytes {
        Text::received(unsafe { crustacean_source_address(self.source) })
            .to_vec()
            .into()
    }

    fn standing(&self) -> Operation<Standing> {
        asked(unsafe { crustacean_source_standing(self.source) })
    }

    fn compact(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_source_compact(self.source, version.0) })
    }

    fn changes(&self, wanted: Wanted) -> Operation<Changes> {
        let (seen, until) = (wanted.seen.0, wanted.until.0);
        asked(unsafe { crustacean_source_changes(self.source, seen, until) })
    }

    fn contents(&self, until: Version) -> Operation<Contents> {
        asked(unsafe { crustacean_source_contents(self.source, until.0) })
    }

    fn count(&self, feat: Feat) {
        unsafe { crustacean_source_count(self.source, feat) };
    }
}

pub struct FlowClient(*mut RawClient);

impl Drop for FlowClient {
    fn drop(&mut self) {
        unsafe { crustacean_client_drop(self.0) };
    }
}

impl Client for FlowClient {
    fn address(&self) -> Bytes {
        Text::received(unsafe { crustacean_client_address(self.0) })
            .to_vec()
            .into()
    }

    fn registration(&self) -> Operation<Registration> {
        asked(unsafe { crustacean_client_registration(self.0) })
    }

    fn prepare(&self, readiness: &Readiness) -> Operation<()> {
        let readiness = readiness.encoded();
        let readiness = Items::from(readiness.as_slice());
        finished(unsafe { crustacean_client_prepare(self.0, readiness) })
    }

    fn replace(&self, snapshot: &Snapshot, version: Version) -> Operation<()> {
        let snapshot = snapshot.encoded();
        let snapshot = Items::from(snapshot.as_slice());
        finished(unsafe { crustacean_client_replace(self.0, snapshot, version.0) })
    }

    fn extend(&self, changes: &[Versioned<Mutation>], latest: Version) -> Operation<()> {
        let changes = changes.to_vec().encoded();
        let changes = Items::from(changes.as_slice());
        finished(unsafe { crustacean_client_extend(self.0, changes, latest.0) })
    }

    fn death(&self) -> Operation<()> {
        finished(unsafe { crustacean_client_death(self.0) })
    }
}

pub struct FlowNewsroom {
    newsroom: *mut RawNewsroom,
    host: FlowHost,
}

impl Newsroom for FlowNewsroom {
    type Host = FlowHost;
    type Client = FlowClient;
    type Followers = FlowFollowers;
    type Source = FlowSource;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn count(&self, push: Push) {
        unsafe { crustacean_newsroom_count(self.newsroom, push) };
    }

    fn fresh_identity(&self) -> Identity {
        fresh_identity()
    }

    fn previous_coordinators(&self) -> Operation<Option<Predecessors>> {
        asked(unsafe { crustacean_newsroom_previous(self.newsroom) })
    }

    fn followers_of(&self, connection: &Bytes) -> Result<FlowFollowers, Fault> {
        let connection = Items::from(connection.as_ref());
        unsafe { crustacean_newsroom_followers(connection) }
            .result()
            .map(|followers| FlowFollowers::received(followers as *mut RawFollowers))
    }
}

#[repr(C)]
pub struct RawElectorate {
    coordinators: u64,
    polling: f64,
    compaction: f64,
    members: i32,
}

impl From<RawElectorate> for Electorate {
    fn from(raw: RawElectorate) -> Self {
        Self {
            members: raw.members as usize,
            coordinators: raw.coordinators,
            pace: Pace {
                polling: raw.polling,
                compaction: (raw.compaction >= 0.0).then_some(raw.compaction),
            },
        }
    }
}

type FlowBroadcaster = Broadcaster<FlowNewsroom>;

fn opened(
    newsroom: *mut RawNewsroom,
    id: RawIdentity,
    feed: Feed<FlowNewsroom>,
    electorate: RawElectorate,
) -> *mut FlowBroadcaster {
    let newsroom = FlowNewsroom {
        newsroom,
        host: host_named(id),
    };
    Box::into_raw(Box::new(Broadcaster::new(
        newsroom,
        feed,
        electorate.into(),
    )))
}

#[exported]
pub extern "C-unwind" fn crustacean_broadcaster_follow(
    newsroom: *mut RawNewsroom,
    id: RawIdentity,
    followers: *mut RawFollowers,
    electorate: RawElectorate,
) -> *mut FlowBroadcaster {
    let feed = Feed::Quorum(FlowFollowers::received(followers));
    opened(newsroom, id, feed, electorate)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_broadcaster_relay(
    newsroom: *mut RawNewsroom,
    id: RawIdentity,
    source: *mut RawSource,
    electorate: RawElectorate,
) -> *mut FlowBroadcaster {
    let host = host_named(unsafe { crustacean_source_id(source) });
    let feed = Feed::Single(FlowSource { source, host });
    opened(newsroom, id, feed, electorate)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_broadcaster_close(broadcaster: *mut FlowBroadcaster) {
    drop(unsafe { Box::from_raw(broadcaster) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_broadcaster_register(
    broadcaster: &FlowBroadcaster,
    client: *mut RawClient,
    details: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let client = FlowClient(client);
    let details = Subscription::decoded(unsafe { details.to_bytes() });
    let registering = details.map(|details| broadcaster.register(client, details));
    completion.run(async move { registering?.await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_broadcaster_extend(
    broadcaster: &FlowBroadcaster,
    changes: Items<u8>,
    latest: i64,
) {
    let changes = Changes::decoded(unsafe { changes.to_bytes() });
    changes.into_iter().for_each(|changes| {
        let news = News {
            mutations: &changes.mutations,
            annotations: &changes.annotations,
            committed: Version(latest),
        };
        broadcaster.extend(&news, Vec::new());
    });
}

#[exported]
pub extern "C-unwind" fn crustacean_broadcaster_compact(
    broadcaster: &FlowBroadcaster,
    version: i64,
) {
    broadcaster.compact(Version(version));
}

#[exported]
pub extern "C-unwind" fn crustacean_broadcaster_report(
    broadcaster: &FlowBroadcaster,
    completion: RawCompletion,
) -> u64 {
    completion.run(ready(Ok(Bytes::from(broadcaster.report().encoded()))))
}

#[exported]
pub extern "C-unwind" fn crustacean_broadcaster_failure(
    broadcaster: &FlowBroadcaster,
    completion: RawCompletion,
) -> u64 {
    completion.run(broadcaster.failure())
}

#[exported]
pub extern "C-unwind" fn crustacean_broadcaster_departure(
    broadcaster: &FlowBroadcaster,
    client: RawIdentity,
    completion: RawCompletion,
) -> u64 {
    let departure = broadcaster.departure(client.into());
    let missing = || Promised::settled(Err(Fault::violated("the client is subscribed")));
    completion.run(departure.unwrap_or_else(missing))
}
