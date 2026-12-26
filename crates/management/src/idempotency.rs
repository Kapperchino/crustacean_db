use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Privilege, Selection, Transaction, persevere},
    trace::Bounds,
    wire::Reader,
};
use crustacean_core::{key::KeyRange, protocol::Direction, version::Version};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
};
use futures::try_join;

const IDS: &[u8] = b"\xff\x02/idmp/";
const IDS_END: &[u8] = b"\xff\x02/idmp0";
const EXPIRED: &[u8] = b"\xff\x02/idmpExpiredVersion";
const READER: &[Privilege] = &[Privilege::ReadSystemKeys, Privilege::ReadLockAware];
const CLEANER: &[Privilege] = &[Privilege::SystemKeys, Privilege::LockAware];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stamp {
    pub version: Version,
    pub time: i64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Status {
    pub bytes: i64,
    pub expired: Stamp,
    pub oldest: Stamp,
}

pub trait Estimating: Transaction {
    fn estimated_bytes(&self, range: &KeyRange) -> Operation<i64>;
}

pub trait Notary: Host {
    fn expired(&self, stored: &[u8]) -> Result<Stamp, Fault>;
    fn record(&self, expired: Stamp) -> Result<Bytes, Fault>;
}

struct Id {
    key: Bytes,
    stamp: Stamp,
}

struct Candidate {
    range: KeyRange,
    stamp: Stamp,
    bytes: i64,
}

enum Search {
    Narrowing(Candidate),
    Settled(Candidate),
}

impl Id {
    fn read(key: Bytes, value: &[u8]) -> Result<Self, Fault> {
        let version = Reader::new(&key[IDS.len()..]).array()?;
        let time = Reader::versioned(value)?.array()?;
        Ok(Self {
            stamp: Stamp {
                version: Version(i64::from_be_bytes(version)),
                time: i64::from_le_bytes(time),
            },
            key,
        })
    }

    async fn at_the_edge(
        transaction: &impl Transaction,
        range: &KeyRange,
        direction: Direction,
    ) -> Result<Option<Self>, Fault> {
        let selection = Selection {
            rows: Some(1),
            direction,
            ..Selection::from(range)
        };
        let rows = transaction.select(&selection).await?.every();
        let first = rows.into_iter().next();
        first.map(|row| Self::read(row.key, &row.value)).transpose()
    }

    fn up_to(&self, version: Version) -> Result<KeyRange, Fault> {
        let end = [IDS, &(version.0 + 1).to_be_bytes()].concat();
        KeyRange::new(self.key.clone(), end.into()).map_err(Fault::genuine)
    }
}

fn ids() -> Result<KeyRange, Fault> {
    KeyRange::new(Bytes::from_static(IDS), Bytes::from_static(IDS_END)).map_err(Fault::genuine)
}

fn now(host: &impl Host) -> i64 {
    host.now() as i64
}

pub async fn status(notary: &impl Notary, transaction: &impl Estimating) -> Result<Status, Fault> {
    persevere(transaction, READER, async |transaction| {
        let ids = ids()?;
        let bytes = transaction.estimated_bytes(&ids);
        let expired = transaction.property(EXPIRED);
        let oldest = Id::at_the_edge(transaction, &ids, Direction::Forward);
        let (bytes, expired, oldest) = try_join!(bytes, expired, oldest)?;
        let expired = expired.map(|stored| notary.expired(&stored)).transpose()?;
        Ok(Status {
            bytes,
            expired: expired.unwrap_or_default(),
            oldest: oldest.map(|id| id.stamp).unwrap_or_default(),
        })
    })
    .await
}

struct Cleaner<'a, H> {
    host: &'a H,
    least_age: f64,
}

impl<H: Notary> Cleaner<'_, H> {
    fn age(&self, stamp: Stamp) -> i64 {
        now(self.host) - stamp.time
    }

    async fn narrow(
        &self,
        transaction: &impl Estimating,
        oldest: &Id,
        every_byte: i64,
        candidate: Candidate,
    ) -> Result<Search, Fault> {
        let range = oldest.up_to(candidate.stamp.version)?;
        match candidate.stamp.version == oldest.stamp.version {
            true => Ok(Search::Settled(Candidate { range, ..candidate })),
            false => {
                let youngest = Id::at_the_edge(transaction, &range, Direction::Reverse).await?;
                let stamp = youngest.map_or(candidate.stamp, |id| id.stamp);
                let range = oldest.up_to(stamp.version)?;
                let bytes = transaction.estimated_bytes(&range).await?;
                let age = self.age(stamp);
                self.host.report(
                    Event::info(c"IdempotencyIdsCleanerCandidateDelete")
                        .unnamed()
                        .detail(c"Range", Bounds(&range).to_string())
                        .detail(c"IdmpKeySizeEstimate", every_byte)
                        .detail(c"YoungestIdAge", age)
                        .detail(c"MinAgeSeconds", self.least_age)
                        .detail(c"ClearRangeSizeEstimate", bytes),
                );
                let candidate = Candidate {
                    range,
                    stamp,
                    bytes,
                };
                Ok(match age as f64 > self.least_age {
                    true => Search::Settled(candidate),
                    false => Search::Narrowing(Candidate {
                        stamp: Stamp {
                            version: Version((oldest.stamp.version.0 + stamp.version.0) / 2),
                            ..stamp
                        },
                        ..candidate
                    }),
                })
            }
        }
    }

    async fn clear(
        &self,
        transaction: &impl Transaction,
        every_byte: i64,
        candidate: &Candidate,
    ) -> Result<(), Fault> {
        let end = candidate.range.end().clone();
        let range = KeyRange::new(Bytes::from_static(IDS), end).map_err(Fault::genuine)?;
        transaction.guard_reads(&range)?;
        transaction.clear(&range)?;
        transaction.set(EXPIRED, &self.host.record(candidate.stamp)?)?;
        self.host.report(
            Event::info(c"IdempotencyIdsCleanerAttempt")
                .unnamed()
                .detail(c"Range", Bounds(&range).to_string())
                .detail(c"IdmpKeySizeEstimate", every_byte)
                .detail(c"ClearRangeSizeEstimate", candidate.bytes)
                .detail(c"ExpiredVersion", candidate.stamp.version.0)
                .detail(c"ExpiredVersionAgeEstimate", self.age(candidate.stamp)),
        );
        transaction.commit().await
    }

    async fn clear_since(
        &self,
        transaction: &impl Estimating,
        ids: &KeyRange,
        oldest: &Id,
    ) -> Result<(), Fault> {
        let every_byte = transaction.estimated_bytes(ids).await?;
        let newest = Id::at_the_edge(transaction, ids, Direction::Reverse).await?;
        let mut search = Search::Narrowing(Candidate {
            range: ids.clone(),
            stamp: newest.map_or(oldest.stamp, |id| id.stamp),
            bytes: 0,
        });
        while let Search::Narrowing(candidate) = search {
            search = self
                .narrow(transaction, oldest, every_byte, candidate)
                .await?;
        }
        match &search {
            Search::Settled(candidate) => self.clear(transaction, every_byte, candidate).await,
            Search::Narrowing(_) => Err(Fault::violated("a search ends settled")),
        }
    }

    async fn attempt(&self, transaction: &impl Estimating) -> Result<(), Fault> {
        let ids = ids()?;
        let oldest = Id::at_the_edge(transaction, &ids, Direction::Forward).await?;
        let is_due = |id: &Id| self.age(id.stamp) as f64 >= self.least_age;
        match oldest.filter(is_due) {
            None => Ok(()),
            Some(oldest) => self.clear_since(transaction, &ids, &oldest).await,
        }
    }
}

pub async fn clean(
    host: &impl Notary,
    transaction: &impl Estimating,
    least_age: f64,
) -> Result<(), Fault> {
    let cleaner = Cleaner { host, least_age };
    persevere(transaction, CLEANER, async |transaction| {
        cleaner.attempt(transaction).await.inspect_err(|fault| {
            let event = Event::info(c"IdempotencyIdsCleanerError").unnamed();
            host.report(event.because(*fault));
        })
    })
    .await
}

pub async fn clean_database<D: Database<Transaction: Estimating>>(
    host: impl Notary,
    database: D,
    least_age: f64,
) -> Result<(), Fault> {
    clean(&host, &database.begin(Dialect::ReadsItsWrites), least_age).await
}

pub async fn database_status<D: Database<Transaction: Estimating>>(
    notary: impl Notary,
    database: D,
) -> Result<Status, Fault> {
    status(&notary, &database.begin(Dialect::ReadsItsWrites)).await
}
