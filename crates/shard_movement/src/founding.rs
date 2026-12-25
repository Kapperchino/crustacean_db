use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_core::tag::{Locality, Tag};

use crate::{
    identity::Id,
    keyspace::{SERVER_LIST, SERVER_METADATA_CHANGE, SERVER_TAGS, TAG_LOCALITIES, owned_by},
    membership::{encode_locality, under},
    placement::{Holding, Naming, Placement, TagBook, encode_tag},
    queue::whole,
    region_map::{Boundary, RegionMap},
};

#[derive(Clone)]
pub struct Founder {
    pub id: Id,
    pub datacenter: Bytes,
    pub listing: Bytes,
    pub entries: Vec<Boundary>,
}

#[derive(Clone)]
pub struct Founding {
    pub naming: Naming,
    pub founders: Vec<Founder>,
    pub change: Id,
    pub shard: Option<Id>,
}

struct Seated {
    founder: Founder,
    tag: Tag,
}

struct Seating {
    writes: Vec<Boundary>,
    seated: Vec<Seated>,
}

fn seat(founders: Vec<Founder>) -> Seating {
    let mut next: BTreeMap<Bytes, Tag> = BTreeMap::new();
    let mut writes = Vec::new();
    let mut seated: Vec<Seated> = founders
        .into_iter()
        .map(|founder| {
            let locality = Locality(next.len() as i8);
            let free = next.entry(founder.datacenter.clone()).or_insert_with(|| {
                writes.push(Boundary {
                    key: under(TAG_LOCALITIES, &founder.datacenter),
                    value: encode_locality(locality),
                });
                Tag { locality, id: 0 }
            });
            let tag = *free;
            free.id += 1;
            Seated { founder, tag }
        })
        .collect();
    seated.sort_by_key(|seated| seated.founder.id);
    Seating { writes, seated }
}

impl Founding {
    pub fn writes(self) -> Vec<Boundary> {
        let Seating { mut writes, seated } = seat(self.founders);
        let ids: Vec<Id> = seated.iter().map(|seated| seated.founder.id).collect();
        let badges: Vec<Boundary> = seated
            .iter()
            .map(|seated| Boundary {
                key: owned_by(SERVER_TAGS, seated.founder.id),
                value: encode_tag(seated.tag),
            })
            .collect();
        let book = TagBook::new(self.naming, &badges);
        seated.into_iter().zip(badges).for_each(|(seated, badge)| {
            let Founder {
                id,
                listing,
                entries,
                ..
            } = seated.founder;
            writes.push(badge);
            writes.push(Boundary {
                key: owned_by(SERVER_LIST, id),
                value: listing,
            });
            writes.extend(entries);
        });
        writes.push(Boundary {
            key: Bytes::from_static(SERVER_METADATA_CHANGE),
            value: Bytes::from(self.change.to_string()),
        });
        let (placement, held) = match self.shard {
            Some(shard) => (
                Placement::settled(ids.clone(), shard).encode_located(),
                Holding::for_move(shard),
            ),
            None => {
                let placement = book.encode(&ids, &[]);
                let placement = placement.expect("new tags are readable");
                (placement, Holding::Assigned)
            }
        };
        let everything = whole();
        let mut fill = |map: RegionMap, value: Bytes| {
            writes.push(Boundary {
                key: map.place(everything.begin()),
                value,
            });
            writes.push(Boundary {
                key: map.place(everything.end()),
                value: Bytes::new(),
            });
        };
        fill(RegionMap::key_servers(), placement);
        ids.iter()
            .for_each(|id| fill(RegionMap::server_keys(*id), held.encode()));
        writes
    }
}
