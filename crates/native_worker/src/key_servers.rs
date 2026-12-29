use bytes::Bytes;
use crustacean_consistency::cluster::{Assignment, ServerId};
use crustacean_core::tag::Tag;
use crustacean_runtime::fault::Fault;
use crustacean_wire::uid::Uid;

const COUNT: usize = 4;
const VERSION_BITS: u64 = 0x0FFF_FFFF_FFFF_FFFF;
const WITH_TAGS: u64 = 0x0FDB_00B0_6301_0000;
const WITH_SHARD_IDS: u64 = 0x0FDB_00B0_7200_0000;
const SERVER_TAGS: usize = b"\xff/serverTag/".len();

fn unreadable() -> Fault {
    Fault::violated("a record of key servers is whole")
}

fn versioned(record: &[u8]) -> Result<(u64, &[u8]), Fault> {
    let (version, body) = record.split_first_chunk().ok_or_else(unreadable)?;
    Ok((u64::from_le_bytes(*version) & VERSION_BITS, body))
}

fn listed<const SIZE: usize>(body: &[u8]) -> Result<(Vec<[u8; SIZE]>, &[u8]), Fault> {
    let (count, rest) = body.split_first_chunk::<COUNT>().ok_or_else(unreadable)?;
    let len = u32::from_le_bytes(*count) as usize * SIZE;
    let (items, rest) = rest.split_at_checked(len).ok_or_else(unreadable)?;
    let items = items.chunks_exact(SIZE);
    let items = items.map(|item| std::array::from_fn(|index| item[index]));
    Ok((items.collect(), rest))
}

pub fn server_id(id: Uid) -> ServerId {
    ServerId([id.first, id.second])
}

struct Tagged {
    server: Uid,
    tag: Tag,
}

impl Tagged {
    fn read(key: &[u8], value: &[u8]) -> Result<Self, Fault> {
        let server = key.get(SERVER_TAGS..).and_then(|id| id.try_into().ok());
        let (_, tag) = versioned(value)?;
        let tag: [u8; Tag::ENCODED_SIZE] = tag.try_into().map_err(|_| unreadable())?;
        Ok(Self {
            server: Uid::from_bytes(server.ok_or_else(unreadable)?),
            tag: tag.into(),
        })
    }
}

pub fn assignment(record: &[u8], tags: &[(Bytes, Bytes)]) -> Result<Assignment, Fault> {
    match record.is_empty() {
        true => Ok(Assignment::default()),
        false => assigned(record, tags),
    }
}

fn assigned(record: &[u8], tags: &[(Bytes, Bytes)]) -> Result<Assignment, Fault> {
    let (version, body) = versioned(record)?;
    match (WITH_TAGS..WITH_SHARD_IDS).contains(&version) {
        true => {
            let (sources, rest) = listed::<{ Tag::ENCODED_SIZE }>(body)?;
            let (destinations, _) = listed::<{ Tag::ENCODED_SIZE }>(rest)?;
            let tags = tags.iter().map(|(key, value)| Tagged::read(key, value));
            let tags: Vec<Tagged> = tags.collect::<Result<_, _>>()?;
            let holders = |wanted: Vec<[u8; Tag::ENCODED_SIZE]>| {
                let holding = tags
                    .iter()
                    .filter(|tagged| wanted.contains(&tagged.tag.encoded()));
                let mut servers: Vec<Uid> = holding.map(|tagged| tagged.server).collect();
                servers.sort();
                servers.into_iter().map(server_id).collect()
            };
            Ok(Assignment {
                sources: holders(sources),
                destinations: holders(destinations),
            })
        }
        false => {
            let (sources, rest) = listed::<{ Uid::SIZE }>(body)?;
            let (destinations, _) = listed::<{ Uid::SIZE }>(rest)?;
            let named = |ids: Vec<[u8; Uid::SIZE]>| {
                let ids = ids.into_iter().map(Uid::from_bytes);
                ids.map(server_id).collect()
            };
            Ok(Assignment {
                sources: named(sources),
                destinations: named(destinations),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIRST: Uid = Uid {
        first: 7,
        second: 1,
    };
    const SECOND: Uid = Uid {
        first: 3,
        second: 2,
    };

    fn record(version: u64, parts: &[&[u8]]) -> Bytes {
        [&version.to_le_bytes(), &parts.concat()[..]]
            .concat()
            .into()
    }

    fn tagged(server: Uid, tag: [u8; 3]) -> (Bytes, Bytes) {
        let key = [&b"\xff/serverTag/"[..], &server.to_bytes()].concat();
        (key.into(), record(0x0FDB_00B0_6201_0001, &[&tag]))
    }

    #[test]
    fn tags_name_the_servers_in_order() {
        let tags = [tagged(FIRST, [0, 1, 0]), tagged(SECOND, [0, 2, 0])];
        let both = record(
            0x0FDB_00B0_6301_0000,
            &[&[2, 0, 0, 0, 0, 1, 0, 0, 2, 0], &[1, 0, 0, 0, 0, 1, 0]],
        );
        let read = assignment(&both, &tags).unwrap();
        assert_eq!(read.sources, [SECOND, FIRST].map(server_id));
        assert_eq!(read.destinations, [server_id(FIRST)]);
    }

    #[test]
    fn records_with_shard_ids_name_the_servers_themselves() {
        let body = [&[1, 0, 0, 0][..], &FIRST.to_bytes(), &[0; 4], &[9; 16]];
        let read = assignment(&record(0x0FDB_00B0_7200_0000, &body), &[]).unwrap();
        assert_eq!(read.sources, [server_id(FIRST)]);
        assert!(read.destinations.is_empty());
    }

    #[test]
    fn nobody_holds_an_empty_record_and_a_torn_one_is_refused() {
        assert_eq!(assignment(b"", &[]).unwrap(), Assignment::default());
        assert!(assignment(&record(0x0FDB_00B0_6301_0000, &[&[1, 0, 0, 0, 0]]), &[]).is_err());
    }
}
