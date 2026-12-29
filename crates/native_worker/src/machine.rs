use std::fs;

use crustacean_wire::uid::Uid;

const PLACES: [&str; 2] = [
    "/dev/shm/fdbserver_shared_memory_id",
    "/tmp/boost_interprocess/fdbserver_shared_memory_id",
];
const NAME: &[u8] = b"machineId\0";
const HEADER: [u8; 16] = [16, 0, 0, 0, 0, 0, 0, 0, 9, 0, 8, 0x21, 0, 0, 0, 0];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MachineId {
    Shared(Uid),
    Invented(Uid),
}

impl MachineId {
    pub fn known() -> Self {
        let segments = PLACES.iter().filter_map(|place| fs::read(place).ok());
        let mut shared = segments.filter_map(|segment| Self::stored_in(&segment));
        shared
            .next()
            .map_or_else(|| Self::Invented(Uid::random()), Self::Shared)
    }

    fn stored_in(segment: &[u8]) -> Option<Uid> {
        const RECORD: usize = HEADER.len() + Uid::SIZE + NAME.len();
        segment.windows(RECORD).find_map(|record| {
            let (header, rest) = record.split_at(HEADER.len());
            let (id, name) = rest.split_first_chunk()?;
            (header == HEADER && name == NAME).then(|| Uid::from_bytes(*id))
        })
    }

    pub fn id(self) -> Uid {
        match self {
            Self::Shared(id) | Self::Invented(id) => id,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_id_is_found_behind_its_header() {
        let id = Uid {
            first: 0xa461_b590_c1b5_aa6a,
            second: 0xd939_4666_0e75_9e3b,
        };
        let record = [&HEADER[..], &id.to_bytes(), NAME].concat();
        let segment = [&[7; 24][..], &record, &[0; 40]].concat();
        assert_eq!(MachineId::stored_in(&segment), Some(id));
        assert_eq!(MachineId::stored_in(&segment[..60]), None);
        assert_eq!(MachineId::stored_in(&[0; 1_000]), None);
    }
}
