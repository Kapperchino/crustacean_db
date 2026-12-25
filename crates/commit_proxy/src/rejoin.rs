use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    interval::Interval,
    key::KeyRange,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Operation},
};

use crate::{
    fields::Fields,
    proxy::Proxy,
    queries::Question,
    server::{TaggedServer, decode_tag, listing_key, tag_of},
    system::{LOCALITIES, SERVER_TAG_HISTORY, SERVER_TAGS},
    uid::Uid,
    world::{Row, StateStore},
};

const HISTORY_SUFFIX: usize = 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FormerTag {
    pub until: Version,
    pub tag: Tag,
}

impl FormerTag {
    pub fn decode(row: &Row) -> Self {
        let suffix: &[u8; HISTORY_SUFFIX] = row.key.last_chunk().expect("history is versioned");
        let version = suffix.first_chunk().expect("a version is 8 bytes long");
        Self {
            until: Version(i64::from_be_bytes(*version)),
            tag: decode_tag(&row.value),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Residence {
    Settled,
    Upgraded(Tag),
    Founding(Tag),
    Moved(Locality),
    Unlisted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rejoin {
    pub tag: Tag,
    pub history: Vec<FormerTag>,
    pub residence: Residence,
}

impl Rejoin {
    pub fn of(store: &impl StateStore, server: Uid, datacenter: &[u8]) -> Option<Self> {
        store.get(&listing_key(server)).map(|_| {
            let tag = tag_of(store, server).expect("a listed server has a tag");
            let history = history_of(store, server);
            let locality = store.get(datacenter).map(|value| decode_locality(&value));
            Self {
                tag,
                history,
                residence: Residence::of(store, tag, locality),
            }
        })
    }

    fn surprise(&self, datacenter: Option<Bytes>) -> Option<Event> {
        let event = |kind| {
            Event::new(Severity::Alarm, kind)
                .by(Reporter::Nobody)
                .detail(c"Tag", self.tag.to_string())
                .detail(c"DcId", datacenter)
        };
        match self.residence {
            Residence::Settled | Residence::Upgraded(_) | Residence::Founding(_) => None,
            Residence::Unlisted => Some(event(c"SSRejoinedWithUnknownLocality")),
            Residence::Moved(locality) => Some(
                event(c"SSRejoinedWithChangedLocality")
                    .detail(c"NewLocality", i64::from(locality.0)),
            ),
        }
    }
}

pub trait RejoinQuery: Question {
    fn server(&self) -> Uid;
    fn datacenter(&self) -> Option<Bytes>;
    fn locality_key(&self) -> Bytes;
    fn answer(self, rejoin: &Rejoin);
}

pub trait RejoinDesk: Proxy {
    type Query: RejoinQuery;

    fn next_rejoin_query(&self) -> Operation<Self::Query>;
}

pub async fn serve_rejoins<P: RejoinDesk>(proxy: P) -> Result<(), Fault> {
    proxy.ready().await?;
    let store = proxy.store();
    proxy.host().report(Event::info(c"ProxyReadyForReads"));
    loop {
        let query = proxy.next_rejoin_query().await?;
        match Rejoin::of(&store, query.server(), &query.locality_key()) {
            None => query.refuse(Fault::genuine(ErrorCode::WORKER_REMOVED)),
            Some(rejoin) => {
                let surprise = rejoin.surprise(query.datacenter());
                surprise
                    .into_iter()
                    .for_each(|event| proxy.host().report(event));
                query.answer(&rejoin);
            }
        }
    }
}

impl Residence {
    fn of(store: &impl StateStore, tag: Tag, locality: Option<Locality>) -> Self {
        match (locality, tag.locality) {
            (Some(locality), current) if locality == current => Self::Settled,
            (Some(locality), Locality::UPGRADED) => Self::Upgraded(Tag {
                locality,
                id: first_free(used_tags(store, locality)),
            }),
            (Some(locality), _) => Self::Moved(locality),
            (None, Locality::UPGRADED) => Self::Founding(Tag {
                locality: next_locality(store),
                id: 0,
            }),
            (None, _) => Self::Unlisted,
        }
    }
}

pub fn first_free(mut used: Vec<u16>) -> u16 {
    used.sort_unstable();
    let gap = (0..).zip(&used).find(|(id, used)| id < *used);
    match (gap, used.last()) {
        (Some((id, _)), _) => id,
        (None, Some(last)) => last + 1,
        (None, None) => 0,
    }
}

fn history_of(store: &impl StateStore, server: Uid) -> Vec<FormerTag> {
    let begin = [SERVER_TAG_HISTORY.prefix(), &server.encoded()].concat();
    let rows = store.scan(Interval::from(&KeyRange::starting_with(begin.into())));
    rows.iter().rev().map(FormerTag::decode).collect()
}

fn used_tags(store: &impl StateStore, locality: Locality) -> Vec<u16> {
    let current = TaggedServer::within(store, SERVER_TAGS.interval());
    let former = store.scan(SERVER_TAG_HISTORY.interval());
    current
        .into_iter()
        .map(|server| server.tag)
        .chain(former.iter().map(|row| decode_tag(&row.value)))
        .filter(|tag| tag.locality == locality)
        .map(|tag| tag.id)
        .collect()
}

fn next_locality(store: &impl StateStore) -> Locality {
    let rows = store.scan(LOCALITIES.interval());
    let localities = rows.iter().map(|row| decode_locality(&row.value).0);
    Locality(localities.fold(-1, i8::max) + 1)
}

fn decode_locality(value: &[u8]) -> Locality {
    let [locality] = Fields::versioned(value).take();
    Locality(i8::from_le_bytes([locality]))
}
