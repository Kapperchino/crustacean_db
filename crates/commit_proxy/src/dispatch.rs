use std::{collections::VecDeque, ops::Range};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, interval::Interval, key::KeyRange, version::Version};
use crustacean_runtime::fault::Fault;

use crate::{
    regions::Regions,
    ruling::Ruling,
    system::{SYSTEM_BEGIN, reaches_system},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Reign {
    since: Version,
    resolver: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SystemKeys {
    Assigned,
    Shared,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    Claimed,
    Everyone,
}

pub struct Resolvers {
    count: usize,
    system_keys: SystemKeys,
    reigns: Regions<VecDeque<Reign>>,
}

impl Resolvers {
    pub fn new(count: usize, system_keys: SystemKeys) -> Self {
        let mut resolvers = Self {
            count,
            system_keys,
            reigns: Regions::everywhere(VecDeque::new()),
        };
        let assigned = match system_keys {
            SystemKeys::Assigned => KeyRange::everything(),
            SystemKeys::Shared => KeyRange::until_key(Bytes::from_static(SYSTEM_BEGIN)),
        };
        resolvers.reassign(&assigned, Version(0), 0);
        resolvers
    }

    pub fn reassign(&mut self, range: &KeyRange, since: Version, resolver: usize) {
        self.reigns
            .carve(range)
            .for_each(|reigns| reigns.push_back(Reign { since, resolver }));
    }

    pub fn forget_before(&mut self, horizon: Version) {
        self.reigns.values_mut().for_each(|reigns| {
            let expired = reigns
                .iter()
                .skip(1)
                .take_while(|reign| reign.since < horizon)
                .count();
            reigns.drain(..expired);
            if let Some(oldest) = reigns.front_mut().filter(|oldest| oldest.since < horizon) {
                oldest.since = Version(0);
            }
        });
        self.reigns.coalesce();
    }

    pub fn assert_coalesced(&self) {
        self.reigns.assert_coalesced();
    }

    pub fn regions(&self) -> usize {
        self.reigns.count()
    }

    fn judges_of_read(&self, read: Interval, snapshot: Version) -> impl Iterator<Item = usize> {
        self.reigns
            .within(read)
            .flat_map(move |reigns| {
                let first = reigns
                    .iter()
                    .rposition(|reign| reign.since < snapshot)
                    .unwrap_or(0);
                reigns.range(first..)
            })
            .map(|reign| reign.resolver)
            .chain(self.judges_of_system(read))
    }

    fn judges_of_write(&self, write: Interval) -> impl Iterator<Item = usize> {
        self.reigns
            .within(write)
            .filter_map(|reigns| reigns.back())
            .map(|reign| reign.resolver)
            .chain(self.judges_of_system(write))
    }

    fn judges_of_system(&self, claim: Interval) -> Range<usize> {
        match self.system_keys {
            SystemKeys::Shared if reaches_system(claim) => 0..self.count,
            SystemKeys::Shared | SystemKeys::Assigned => 0..0,
        }
    }
}

struct Share {
    transaction: usize,
    reads: Range<usize>,
    writes: Range<usize>,
}

#[derive(Default)]
struct Parcel {
    shares: Vec<Share>,
    reads: Vec<u32>,
    writes: Vec<u32>,
}

impl Parcel {
    fn share(&mut self, transaction: usize) -> &mut Share {
        let opened = self
            .shares
            .last()
            .is_some_and(|share| share.transaction == transaction);
        if !opened {
            self.shares.push(Share {
                transaction,
                reads: self.reads.len()..self.reads.len(),
                writes: self.writes.len()..self.writes.len(),
            });
        }
        self.shares.last_mut().expect("a share is open")
    }

    fn read(&mut self, transaction: usize, read: u32) {
        let known = self.share(transaction).reads.clone();
        if self.reads[known].last() != Some(&read) {
            self.reads.push(read);
            self.share(transaction).reads.end += 1;
        }
    }

    fn write(&mut self, transaction: usize, write: u32) {
        let known = self.share(transaction).writes.clone();
        if self.writes[known].last() != Some(&write) {
            self.writes.push(write);
            self.share(transaction).writes.end += 1;
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Placement {
    pub resolver: usize,
    pub position: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Handout<'a> {
    pub transaction: usize,
    pub reads: &'a [u32],
    pub writes: &'a [u32],
}

fn hand_to(
    judges: impl Iterator<Item = usize>,
    mut hand: impl FnMut(usize),
) -> Result<(), ErrorCode> {
    let handed = judges.fold(0, |handed, judge| {
        hand(judge);
        handed + 1
    });
    match handed {
        0 => Err(Fault::violated("every transaction has a judge").code),
        _ => Ok(()),
    }
}

pub struct Dispatch {
    transactions: usize,
    parcels: Vec<Parcel>,
}

impl Dispatch {
    pub fn to(resolvers: &Resolvers) -> Self {
        Self {
            transactions: 0,
            parcels: std::iter::repeat_with(Parcel::default)
                .take(resolvers.count)
                .collect(),
        }
    }

    pub fn add<'a>(
        &mut self,
        resolvers: &Resolvers,
        reach: Reach,
        snapshot: Version,
        reads: impl Iterator<Item = Interval<'a>>,
        writes: impl Iterator<Item = Interval<'a>>,
    ) -> Result<(), ErrorCode> {
        let transaction = self.transactions;
        self.transactions += 1;
        for (index, read) in (0..).zip(reads) {
            hand_to(resolvers.judges_of_read(read, snapshot), |judge| {
                self.parcels[judge].read(transaction, index);
            })?;
        }
        for (index, write) in (0..).zip(writes) {
            hand_to(resolvers.judges_of_write(write), |judge| {
                self.parcels[judge].write(transaction, index);
            })?;
        }
        match reach {
            Reach::Claimed => {}
            Reach::Everyone => self.parcels.iter_mut().for_each(|parcel| {
                parcel.share(transaction);
            }),
        }
        Ok(())
    }

    pub fn handouts(&self, resolver: usize) -> impl Iterator<Item = Handout<'_>> {
        let parcel = &self.parcels[resolver];
        parcel.shares.iter().map(|share| Handout {
            transaction: share.transaction,
            reads: &parcel.reads[share.reads.clone()],
            writes: &parcel.writes[share.writes.clone()],
        })
    }

    pub fn placements(&self, transaction: usize) -> impl Iterator<Item = Placement> {
        self.parcels
            .iter()
            .enumerate()
            .filter_map(move |(resolver, parcel)| {
                parcel
                    .shares
                    .binary_search_by_key(&transaction, |share| share.transaction)
                    .ok()
                    .map(|position| Placement { resolver, position })
            })
    }

    pub fn original_read(&self, placement: Placement, read: usize) -> u32 {
        let parcel = &self.parcels[placement.resolver];
        parcel.reads[parcel.shares[placement.position].reads.clone()][read]
    }

    pub fn combine(
        &self,
        rulings: impl Iterator<Item = impl ExactSizeIterator<Item = Ruling>>,
    ) -> Vec<Ruling> {
        self.parcels.iter().zip(rulings).fold(
            vec![Ruling::Committed; self.transactions],
            |mut combined, (parcel, rulings)| {
                assert_eq!(
                    parcel.shares.len(),
                    rulings.len(),
                    "a resolver rules on every transaction it was sent"
                );
                for (share, ruling) in parcel.shares.iter().zip(rulings) {
                    let current = &mut combined[share.transaction];
                    *current = ruling.min(*current);
                }
                combined
            },
        )
    }
}
