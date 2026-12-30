use std::rc::Rc;

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, Transaction, persevere};
use crustacean_configuration::{
    archive::Enrolment,
    broadcaster::{Broadcaster, Electorate, Feed},
    enrolment::{Readiness, Registration},
    follower::{Contents, Quorum, Rollforward, Snapshot, Standing, Wanted},
    followers::{Errand, Followers, Party},
    generation::Generation,
    mutation::{Changes, Mutation, Versioned},
    newsroom::{Client, Newsroom, Predecessors, Push, Role, Subscription},
    paxos::Pace,
    simple::{Feat, Source},
};
use crustacean_coordination::identity::Identity;
use crustacean_core::{address::Contact, error::ErrorCode, version::Version};
use crustacean_native_coordinator::{
    knobs::{changes, changes_reply, entries, snapshot, wire_mutation},
    translation::identity,
};
use crustacean_native_database::database::NativeDatabase;
use crustacean_native_network::{
    cluster::{Cluster, Coordinator},
    seat::Seat,
    station::NativeNetwork,
};
use crustacean_runtime::{
    deadline::within,
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_transport::station::Station;
use crustacean_wire::{
    address::RequestStream,
    domain::Flag,
    interface::configuration::{
        BroadcastInterface, ChangesReply, ChangesRequest, CommittedVersionReply,
        CommittedVersionRequest, CompactRequest, KnobChangesRequest, KnobSnapshotRequest,
        ReadyRequest, RegisteredRequest, RollforwardRequest, SnapshotAndChangesReply,
        SnapshotAndChangesRequest, VersionedMutation,
    },
    reply::{ReplyPromise, Request},
};
use futures::{FutureExt, future::ready};

use super::city::digest;
use crate::{
    household::Household,
    insistence::{insist, unless_gone},
    voice::Voice,
};

const CONTENTS: u64 = 18;
const CHANGES: u64 = 19;
const COMPACT: u64 = 20;
const ROLLFORWARD: u64 = 21;
const STANDING: u64 = 22;
const PATIENCE: f64 = 3.0;
const OWN_UPDATE: f64 = 1.0;
const PACE: Pace = Pace {
    polling: 0.5,
    compaction: Some(300.0),
};
const PREVIOUS_COORDINATORS: &[u8] = b"\xff/previousCoordinators";
const READING: [Privilege; 2] = [Privilege::SystemKeys, Privilege::FirstInLine];
const MALFORMED: Fault = Fault::genuine(ErrorCode::CONNECTION_STRING_INVALID);

pub type KnobPress = Broadcaster<NativeNewsroom>;

pub struct NativeNewsroom {
    voice: Voice,
    network: NativeNetwork,
    previous: Eventual<Option<Bytes>>,
}

pub struct Subscriber {
    pub network: NativeNetwork,
    pub worker: BroadcastInterface,
    pub watcher: Eventual<()>,
}

pub struct Nodes {
    voice: Voice,
    network: NativeNetwork,
    places: Rc<Vec<Coordinator>>,
}

pub struct Readers {
    voice: Voice,
    network: NativeNetwork,
    places: Vec<Coordinator>,
}

pub enum Nobody {}

fn parsed(connection: &Bytes) -> Result<Cluster, Fault> {
    let text = String::from_utf8_lossy(connection);
    text.parse().map_err(|_| MALFORMED)
}

async fn asked<Q: Request>(
    network: NativeNetwork,
    stream: RequestStream,
    request: impl Fn(ReplyPromise<Q::Reply>) -> Q,
) -> Result<Q::Reply, Fault>
where
    Q::Reply: Clone + 'static,
{
    let place = network.station().place(&stream);
    unless_gone(insist(network, place, request).await).await
}

fn standing(reply: CommittedVersionReply) -> Standing {
    Standing {
        enrolment: enrolment(reply.registered),
        compacted: reply.last_compacted,
        generation: Generation {
            committed: reply.last_committed,
            live: reply.last_live,
        },
    }
}

fn enrolment(registered: Flag) -> Enrolment {
    match registered {
        Flag::On => Enrolment::Registered,
        Flag::Off => Enrolment::Unregistered,
    }
}

fn contents(reply: SnapshotAndChangesReply) -> Contents {
    Contents {
        version: reply.version,
        snapshot: snapshot(reply.snapshot),
        changes: changes(reply.changes, reply.annotations),
    }
}

async fn previous_coordinators(household: Rc<Household>) -> Result<Option<Bytes>, Fault> {
    let database =
        NativeDatabase::open_for_server(&household.network, household.cluster_file.clone())?;
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let stored = persevere(&transaction, &READING, async |transaction| {
        transaction.get(PREVIOUS_COORDINATORS).await
    });
    let stored = stored.await;
    database.close();
    stored
}

pub fn open(household: &Rc<Household>, voice: &Voice, cluster: &Cluster) -> KnobPress {
    let coordinators = digest(cluster.to_string().as_bytes());
    let nodes = Nodes {
        voice: voice.clone(),
        network: household.network.clone(),
        places: Rc::new(cluster.coordinators()),
    };
    let electorate = Electorate {
        members: nodes.places.len(),
        coordinators,
        pace: PACE,
    };
    voice.report(
        Event::info(c"ConfigBroadcasterStartingConsumer")
            .detail(c"UsingSimpleConsumer", 0_i64)
            .detail(c"CoordinatorsCount", electorate.members)
            .detail(c"CoordinatorsHash", coordinators.to_string()),
    );
    let newsroom = NativeNewsroom {
        voice: voice.clone(),
        network: household.network.clone(),
        previous: Eventual::launch(previous_coordinators(household.clone())),
    };
    Broadcaster::new(newsroom, Feed::Quorum(nodes), electorate)
}

impl Newsroom for NativeNewsroom {
    type Host = Voice;
    type Client = Subscriber;
    type Followers = Nodes;
    type Source = Nobody;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn count(&self, _push: Push) {}

    fn fresh_identity(&self) -> Identity {
        identity(self.voice.host.random_id())
    }

    fn previous_coordinators(&self) -> Operation<Option<Predecessors>> {
        let previous = self.previous.clone();
        async move {
            let connection = previous.await?;
            Ok(connection.map(|connection| Predecessors {
                coordinators: digest(&connection),
                connection,
            }))
        }
        .boxed_local()
    }

    fn followers_of(&self, connection: &Bytes) -> Result<Nodes, Fault> {
        Ok(Nodes {
            voice: self.voice.clone(),
            network: self.network.clone(),
            places: Rc::new(parsed(connection)?.coordinators()),
        })
    }
}

impl Subscriber {
    fn contact(&self) -> Contact {
        let place = self.network.station().place(&self.worker.registered);
        place.contact
    }

    fn restart_delay(&self) -> f64 {
        match self.contact().primary == self.network.station().contact().primary {
            true => OWN_UPDATE,
            false => 0.0,
        }
    }
}

impl Client for Subscriber {
    fn address(&self) -> Bytes {
        self.contact().primary.to_string().into()
    }

    fn registration(&self) -> Operation<Registration> {
        let asked = asked(
            self.network.clone(),
            self.worker.registered.clone(),
            |reply| RegisteredRequest { reply },
        );
        async move {
            let reply = asked.await?;
            Ok(Registration {
                enrolment: enrolment(reply.registered),
                seen: reply.last_seen,
            })
        }
        .boxed_local()
    }

    fn prepare(&self, readiness: &Readiness) -> Operation<()> {
        let readiness = readiness.clone();
        let asked = asked(
            self.network.clone(),
            self.worker.ready.clone(),
            move |reply| ReadyRequest {
                coordinators: readiness.coordinators,
                snapshot: entries(&readiness.snapshot),
                snapshot_version: readiness.version,
                live_version: readiness.live,
                reply,
            },
        );
        async move { asked.await.map(drop) }.boxed_local()
    }

    fn replace(&self, snapshot: &Snapshot, version: Version) -> Operation<()> {
        let (snapshot, restart_delay) = (snapshot.clone(), self.restart_delay());
        let asked = asked(
            self.network.clone(),
            self.worker.snapshot.clone(),
            move |reply| KnobSnapshotRequest {
                version,
                snapshot: entries(&snapshot),
                restart_delay,
                reply,
            },
        );
        async move { asked.await.map(drop) }.boxed_local()
    }

    fn extend(&self, changes: &[Versioned<Mutation>], latest: Version) -> Operation<()> {
        let restart_delay = self.restart_delay();
        let changes = changes.iter().map(|versioned| VersionedMutation {
            version: versioned.version,
            mutation: wire_mutation(&versioned.content),
        });
        let changes: Vec<VersionedMutation> = changes.collect();
        let asked = asked(
            self.network.clone(),
            self.worker.changes.clone(),
            move |reply| KnobChangesRequest {
                most_recent: latest,
                changes: changes.clone(),
                restart_delay,
                reply,
            },
        );
        async move { asked.await.map(drop) }.boxed_local()
    }

    fn death(&self) -> Operation<()> {
        self.watcher.clone().into_future().boxed_local()
    }
}

impl Nodes {
    fn seat<Q: Request>(&self, member: usize, token: u64) -> Seat<Q>
    where
        Q::Reply: Clone + 'static,
    {
        Seat::at(&self.network, &self.places[member], token)
    }
}

impl Followers for Nodes {
    type Host = Voice;
    type Party = Readers;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn count(&self) -> usize {
        self.places.len()
    }

    fn address(&self, member: usize) -> Bytes {
        match &self.places[member] {
            Coordinator::Address(address) => address.to_string().into(),
            Coordinator::Name(name) => name.to_string().into(),
        }
    }

    fn standing(&self, member: usize) -> Operation<Standing> {
        let (seat, voice) = (self.seat(member, STANDING), self.voice.clone());
        async move {
            let request = |reply| CommittedVersionRequest { reply };
            within(&voice, PATIENCE, seat.insist(request))
                .await
                .map(standing)
        }
        .boxed_local()
    }

    fn roll_forward(&self, member: usize, request: &Rollforward) -> Operation<()> {
        let (seat, voice) = (self.seat(member, ROLLFORWARD), self.voice.clone());
        let request = request.clone();
        async move {
            let ChangesReply {
                changes,
                annotations,
            } = changes_reply(&request.changes);
            let request = |reply| RollforwardRequest {
                rollback: request.rollback,
                last_known: request.known,
                target: request.target,
                mutations: changes.clone(),
                annotations: annotations.clone(),
                special_zero_quorum: match request.quorum {
                    Quorum::SpecialZero => Flag::On,
                    Quorum::Usual => Flag::Off,
                },
                reply,
            };
            within(&voice, PATIENCE, seat.insist(request))
                .await
                .map(drop)
        }
        .boxed_local()
    }

    fn compact(&self, member: usize, version: Version) -> Operation<()> {
        let seat = self.seat(member, COMPACT);
        async move {
            let request = |reply| CompactRequest { version, reply };
            seat.insist(request).await.map(drop)
        }
        .boxed_local()
    }

    fn gather(&self, readers: &[usize], _errand: Errand) -> Operation<Readers> {
        let readers = Readers {
            voice: self.voice.clone(),
            network: self.network.clone(),
            places: readers
                .iter()
                .map(|reader| self.places[*reader].clone())
                .collect(),
        };
        ready(Ok(readers)).boxed_local()
    }
}

impl Readers {
    fn seat<Q: Request>(&self, token: u64) -> Result<Seat<Q>, Fault>
    where
        Q::Reply: Clone + 'static,
    {
        let count = self.places.len() as i64;
        let chosen = (count > 0).then(|| self.voice.between(0..count) as usize);
        let place = chosen.and_then(|chosen| self.places.get(chosen));
        let place = place.ok_or_else(|| Fault::violated("a party of readers has a member"))?;
        Ok(Seat::at(&self.network, place, token))
    }
}

impl Party for Readers {
    fn changes(&self, wanted: Wanted) -> Operation<Changes> {
        let (seat, voice) = (self.seat(CHANGES), self.voice.clone());
        async move {
            let seat = seat?;
            let request = |reply| ChangesRequest {
                last_seen: wanted.seen,
                most_recent: wanted.until,
                reply,
            };
            let reply = within(&voice, PATIENCE, seat.insist(request)).await?;
            Ok(changes(reply.changes, reply.annotations))
        }
        .boxed_local()
    }

    fn contents(&self, until: Version) -> Operation<Contents> {
        let (seat, voice) = (self.seat(CONTENTS), self.voice.clone());
        async move {
            let seat = seat?;
            let request = |reply| SnapshotAndChangesRequest {
                reply,
                most_recent: until,
            };
            within(&voice, PATIENCE, seat.insist(request))
                .await
                .map(contents)
        }
        .boxed_local()
    }
}

impl Source for Nobody {
    type Host = Voice;

    fn host(&self) -> &Voice {
        match *self {}
    }

    fn address(&self) -> Bytes {
        match *self {}
    }

    fn standing(&self) -> Operation<Standing> {
        match *self {}
    }

    fn compact(&self, _version: Version) -> Operation<()> {
        match *self {}
    }

    fn changes(&self, _wanted: Wanted) -> Operation<Changes> {
        match *self {}
    }

    fn contents(&self, _until: Version) -> Operation<Contents> {
        match *self {}
    }

    fn count(&self, _feat: Feat) {
        match *self {}
    }
}

pub fn subscription(
    worker: &BroadcastInterface,
    classes: Vec<Bytes>,
    seen: Version,
    role: Role,
) -> Subscription {
    Subscription {
        identity: identity(worker.id),
        classes: classes.into_iter().collect(),
        seen,
        role,
    }
}
