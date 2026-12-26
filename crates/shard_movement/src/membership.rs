use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
};
use futures::{future::try_join_all, try_join};

use crate::{
    database::{Database, Dialect, Isolation, Privilege, Retrying, Transaction},
    identity::Id,
    jobs::Job,
    keyspace::{
        LOG_DATACENTERS, SERVER_LIST, SERVER_METADATA_CHANGE, SERVER_TAG_CONFLICTS,
        SERVER_TAG_HISTORY, SERVER_TAGS, TAG_LOCALITIES, TWIN_QUARANTINE, owned_by,
    },
    lease::{Intent, Lease},
    mover::{Mover, everything, read_holding, report_failure},
    placement::{Badge, decode_tag, encode_tag},
    queue::whole,
    reading::Reading,
    reasons::RECRUITMENT_FAILED,
    region_map::{Boundary, Portion, RegionMap, Rows},
    tuning::Switch,
    wire::{Reader, SERVER_TAG, Writer},
};

const REFUSED: Fault = Fault::genuine(RECRUITMENT_FAILED);

#[derive(Clone)]
pub struct Recruit {
    pub id: Id,
    pub pair: Option<Id>,
    pub datacenter: Bytes,
    pub bans: Vec<Bytes>,
    pub bans_by_place: Vec<Bytes>,
    pub listing: Bytes,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Enrolled {
    pub version: Version,
    pub tag: Tag,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Vacancy {
    Vacant,
    Occupied,
}

pub fn encode_locality(locality: Locality) -> Bytes {
    Writer::new(SERVER_TAG)
        .with(&locality.0.to_le_bytes())
        .finish()
}

fn decode_locality(value: &Bytes) -> Result<Locality, Fault> {
    let mut reader = Reader::new(value);
    reader.release()?;
    Ok(Locality(reader.byte()))
}

fn datacenter_in(prefix: &[u8], row: &Boundary) -> Bytes {
    row.key.slice(prefix.len()..)
}

pub fn under(prefix: &[u8], suffix: &[u8]) -> Bytes {
    [prefix, suffix].concat().into()
}

pub fn vacant_tag(used: &[u16], skipped: u16) -> u16 {
    let mut used = used.to_vec();
    used.sort_unstable();
    let last = used.last().copied();
    let (mut tag, mut passed, mut left) = (0, 0, skipped);
    while last.is_some_and(|last| tag <= last && (used[passed] <= tag || left > 0)) {
        match used[passed] <= tag {
            true => passed += 1,
            false => left -= 1,
        }
        tag += 1;
    }
    tag + left
}

enum Seat {
    Known(Locality),
    New(Locality),
}

fn seat(rows: &[Boundary], datacenter: &Bytes) -> Result<Seat, Fault> {
    let known = rows
        .iter()
        .find(|row| datacenter_in(TAG_LOCALITIES, row) == *datacenter);
    let localities = rows.iter().map(|row| decode_locality(&row.value));
    let localities: Vec<Locality> = localities.collect::<Result<_, _>>()?;
    let highest = localities.iter().map(|locality| locality.0);
    let next = highest.fold(0, i8::max).checked_add(1);
    match known {
        Some(row) => decode_locality(&row.value).map(Seat::Known),
        None => next.map(Locality).map(Seat::New).ok_or(REFUSED),
    }
}

pub async fn enroll<M: Mover>(mover: M, recruit: Recruit) -> Result<Enrolled, Fault> {
    let transaction = mover.database().begin(Dialect::ReadsItsWrites);
    let mut skips = 1;
    let mut enrollment = Enrollment::default();
    let mut outcome = Retrying::on(&transaction)
        .settle(enroll_once(
            &mover,
            &transaction,
            &mut enrollment,
            &recruit,
            skips,
        ))
        .await;
    while let Err(fault) = outcome {
        match fault.code {
            ErrorCode::COMMIT_UNKNOWN_RESULT => Err(REFUSED)?,
            ErrorCode::NOT_COMMITTED => skips = mover.rules().tag_skips,
            _ => {}
        }
        transaction.recover(fault).await?;
        outcome = Retrying::on(&transaction)
            .settle(enroll_once(
                &mover,
                &transaction,
                &mut enrollment,
                &recruit,
                skips,
            ))
            .await;
    }
    outcome
}

async fn in_turn<T, R: Future<Output = Result<T, Fault>>>(
    reads: impl IntoIterator<Item = R>,
) -> Result<Vec<T>, Fault> {
    let reads: Vec<R> = reads.into_iter().collect();
    let mut values = Vec::with_capacity(reads.len());
    for read in reads {
        values.push(read.await?);
    }
    Ok(values)
}

#[derive(Default)]
struct Enrollment {
    localities: Reading<Rows>,
    listing: Reading<Option<Bytes>>,
    bans: Vec<Reading<Option<Bytes>>>,
    bans_by_place: Vec<Job<Option<Bytes>>>,
    tags: Reading<Rows>,
    history: Reading<Rows>,
}

async fn enroll_once<M: Mover>(
    mover: &M,
    transaction: &impl Transaction,
    enrollment: &mut Enrollment,
    recruit: &Recruit,
    skips: i32,
) -> Result<Enrolled, Fault> {
    transaction.claim(Privilege::ChangeSystemKeys);
    let id = recruit.id;
    let all = |prefix, isolation| transaction.select(&everything(prefix, isolation));
    let localities = all(TAG_LOCALITIES, Isolation::Serializable);
    let localities = enrollment.localities.renew(localities);
    let listing = transaction.get(&owned_by(SERVER_LIST, id));
    let listing = enrollment.listing.renew(listing);
    enrollment
        .bans
        .resize_with(recruit.bans.len(), Reading::default);
    let bans = enrollment.bans.iter_mut().zip(&recruit.bans);
    let bans: Vec<_> = bans
        .map(|(reading, ban)| reading.renew(transaction.get(ban)))
        .collect();
    enrollment.bans_by_place.clear();
    let bans_by_place = recruit.bans_by_place.iter();
    let bans_by_place = bans_by_place.map(|ban| Job::start(transaction.get(ban)));
    enrollment.bans_by_place.extend(bans_by_place);
    let tags = all(SERVER_TAGS, Isolation::Snapshot);
    let tags = enrollment.tags.renew(tags);
    let history = all(SERVER_TAG_HISTORY, Isolation::Snapshot);
    let history = enrollment.history.renew(history);
    let (localities, _, tags, history, bans) =
        try_join!(localities, listing, tags, history, try_join_all(bans))?;
    let bans_by_place = in_turn(enrollment.bans_by_place.iter().map(Job::outcome)).await?;
    let banned = bans.iter().chain(&bans_by_place).any(Option::is_some);
    (!banned).then_some(()).ok_or(REFUSED)?;
    let (localities, tags, history) = (localities.complete(), tags.complete(), history.complete());
    let tag = match recruit.pair {
        Some(pair) => {
            let badges = tags.iter().map(Badge::try_from);
            let badges: Vec<Badge> = badges.collect::<Result<_, _>>()?;
            let mut badges = badges.into_iter();
            let badge = badges.find(|badge| badge.server == pair).ok_or(REFUSED)?;
            write(transaction, &mover.twin_entry(pair, id));
            badge.tag
        }
        None => {
            let locality = match seat(localities, &recruit.datacenter)? {
                Seat::Known(locality) => locality,
                Seat::New(locality) => {
                    let key = under(TAG_LOCALITIES, &recruit.datacenter);
                    transaction.set(&key, &encode_locality(locality));
                    locality
                }
            };
            let skipped = mover.between(0..i64::from(skips)) as u16;
            let used = tags.iter().chain(history).map(|row| decode_tag(&row.value));
            let used: Vec<Tag> = used.collect::<Result<_, _>>()?;
            let used = used.into_iter().filter(|tag| tag.locality == locality);
            let used: Vec<u16> = used.map(|tag| tag.id).collect();
            let tag = Tag {
                locality,
                id: vacant_tag(&used, skipped),
            };
            transaction.set(&owned_by(SERVER_TAGS, id), &encode_tag(tag));
            let claimed = KeyRange::single(under(SERVER_TAG_CONFLICTS, &tag.encoded()));
            transaction.guard_reads(&claimed);
            transaction.guard_writes(&claimed);
            if mover.rules().mirrored_twins.is_on() {
                warn_of_mirrors(mover);
                write(transaction, &mover.twin_entry(id, id));
            }
            tag
        }
    };
    write(transaction, &mover.metadata_entry(id));
    note_metadata_change(mover, transaction);
    transaction.set(&owned_by(SERVER_LIST, id), &recruit.listing);
    transaction.commit().await?;
    let version = transaction.committed_version();
    mover.report(
        Event::info(c"AddedStorageServerSystemKey")
            .unnamed()
            .detail(c"ServerID", id)
            .detail(c"CommitVersion", version.0),
    );
    Ok(Enrolled { version, tag })
}

fn write(transaction: &impl Transaction, entry: &Boundary) {
    transaction.set(&entry.key, &entry.value);
}

fn erase(transaction: &impl Transaction, key: Bytes) {
    transaction.clear(&KeyRange::single(key));
}

fn warn_of_mirrors(mover: &impl Mover) {
    mover.report(Event::error(c"TSSIdentityMappingEnabled").unnamed());
}

fn note_metadata_change(mover: &impl Mover, transaction: &impl Transaction) {
    let change = Bytes::from(mover.random_id().to_string());
    transaction.set(&Bytes::from_static(SERVER_METADATA_CHANGE), &change);
}

pub async fn vacancy(
    host: &impl Host,
    transaction: &impl Transaction,
    server: Id,
) -> Result<Vacancy, Fault> {
    let regions = RegionMap::server_keys(server)
        .read(transaction, &whole(), Portion::FIRST)
        .await?;
    let region = regions.first().expect("the key space has a region");
    let is_only = region.keys.end() == whole().end();
    if !is_only && region.value == region.next {
        host.report(
            Event::info(c"ServerKeysCoalescingError")
                .about(server)
                .detail(c"Key1", region.keys.begin())
                .detail(c"Key2", region.keys.end())
                .detail(c"Value", &region.value),
        );
        panic!("neighbouring regions differ");
    }
    let holding = read_holding(host, &region.value)?;
    host.mention(
        Event::new(Severity::Verbose, c"CanRemoveStorageServer"),
        |event| {
            event
                .unnamed()
                .detail(c"ServerID", server)
                .detail(c"Key1", region.keys.begin())
                .detail(c"Value1", &region.value)
                .detail(c"Key2", region.keys.end())
                .detail(c"Value2", &region.next)
        },
    );
    match is_only && !holding.is_assigned() {
        true => Ok(Vacancy::Vacant),
        false => Ok(Vacancy::Occupied),
    }
}

#[derive(Clone)]
pub struct Dismissal {
    pub server: Id,
    pub pair: Option<Id>,
    pub lease: Lease,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Attempt {
    First,
    Repeated,
}

enum Step {
    Occupied,
    Dismissed,
}

#[derive(Default)]
struct Eviction {
    listing: Reading<Option<Bytes>>,
    tags: Reading<Rows>,
    history: Reading<Rows>,
    localities: Reading<Rows>,
    logs: Reading<Rows>,
}

struct Registrar<M: Mover> {
    mover: M,
    order: Dismissal,
    attempt: Attempt,
    refusals: i64,
    eviction: Eviction,
}

impl<M: Mover> Registrar<M> {
    async fn dismiss_once(&mut self, transaction: &impl Transaction) -> Result<Step, Fault> {
        let (mover, server) = (self.mover.clone(), self.order.server);
        transaction.claim(Privilege::FirstInLine);
        transaction.claim(Privilege::ChangeSystemKeys);
        let lease = self.order.lease;
        lease.hold(&mover, transaction, Intent::Change).await?;
        let version = transaction.read_version().await?;
        mover.report(
            Event::info(c"RemoveStorageServerLocked")
                .unnamed()
                .detail(c"ServerID", server)
                .detail(c"Version", version.0),
        );
        match vacancy(&mover, transaction, server).await? {
            Vacancy::Vacant => self.erase(transaction).await,
            Vacancy::Occupied => self.wait_for_vacancy(transaction).await,
        }
    }

    async fn erase(&mut self, transaction: &impl Transaction) -> Result<Step, Fault> {
        let (mover, server) = (self.mover.clone(), self.order.server);
        let listing_key = owned_by(SERVER_LIST, server);
        let all = |prefix| transaction.select(&everything(prefix, Isolation::Serializable));
        let eviction = &mut self.eviction;
        let listing = eviction.listing.renew(transaction.get(&listing_key));
        let tags = eviction.tags.renew(all(SERVER_TAGS));
        let history = eviction.history.renew(all(SERVER_TAG_HISTORY));
        let localities = eviction.localities.renew(all(TAG_LOCALITIES));
        let logs = eviction.logs.renew(all(LOG_DATACENTERS));
        let (listing, tags, history, localities, logs) =
            try_join!(listing, tags, history, localities, logs)?;
        match (listing, self.attempt) {
            (None, Attempt::Repeated) => Ok(Step::Dismissed),
            (None, Attempt::First) => {
                let event = Event::error(c"RemoveInvalidServer").unnamed();
                mover.report(event.detail(c"ServerID", server));
                panic!("a removed server is listed");
            }
            (Some(_), _) => {
                let register = Register {
                    tags: tags.complete(),
                    history: history.complete(),
                    localities: localities.complete(),
                    logs: logs.complete(),
                };
                let unused = register.unused_locality(server)?;
                unused.into_iter().for_each(|key| erase(transaction, key));
                erase(transaction, listing_key);
                erase(transaction, owned_by(SERVER_TAGS, server));
                let history = KeyRange::starting_with(owned_by(SERVER_TAG_HISTORY, server));
                transaction.clear(&history);
                self.erase_twin(transaction).await?;
                erase(transaction, mover.metadata_key(server));
                note_metadata_change(&mover, transaction);
                self.attempt = Attempt::Repeated;
                transaction.commit().await?;
                mover.report(
                    Event::info(c"RemoveStorageServer")
                        .unnamed()
                        .detail(c"State", "Success")
                        .detail(c"ServerID", server)
                        .detail(c"CommitVersion", transaction.committed_version().0),
                );
                Ok(Step::Dismissed)
            }
        }
    }

    async fn erase_twin(&self, transaction: &impl Transaction) -> Result<(), Fault> {
        let (mover, server) = (&self.mover, self.order.server);
        match (mover.rules().mirrored_twins, self.order.pair) {
            (Switch::On, _) => {
                warn_of_mirrors(mover);
                erase(transaction, mover.twin_entry(server, server).key);
            }
            (Switch::Off, Some(pair)) => {
                erase(transaction, mover.twin_entry(pair, server).key);
                let quarantine = owned_by(TWIN_QUARANTINE, server);
                let quarantined = transaction.get(&quarantine).await?;
                quarantined
                    .into_iter()
                    .for_each(|_| erase(transaction, quarantine.clone()));
            }
            (Switch::Off, None) => {}
        }
        Ok(())
    }

    async fn wait_for_vacancy(&mut self, transaction: &impl Transaction) -> Result<Step, Fault> {
        let mover = &self.mover;
        mover.report(
            Event::new(Severity::Warning, c"NoCanRemove")
                .unnamed()
                .detail(c"Count", self.refusals)
                .detail(c"ServerID", self.order.server),
        );
        self.refusals += 1;
        let pause = mover.rules().removal_pause;
        let priority = Priority::DATA_DISTRIBUTION_LAUNCH;
        mover.pause_about(pause, priority).await?;
        transaction.reset();
        let retrying = Event::info(c"RemoveStorageServerRetrying").unnamed();
        mover.report(retrying.detail(c"CanRemove", Switch::Off));
        Ok(Step::Occupied)
    }

    async fn advance(&mut self, transaction: &impl Transaction) -> Result<Step, Fault> {
        match Retrying::on(transaction)
            .settle(self.dismiss_once(transaction))
            .await
        {
            Ok(step) => Ok(step),
            Err(fault) => {
                transaction.recover(fault).await?;
                let retrying = Event::info(c"RemoveStorageServerRetrying").unnamed();
                report_failure(&self.mover, retrying, fault);
                Ok(Step::Occupied)
            }
        }
    }

    async fn run(&mut self) -> Result<(), Fault> {
        let transaction = self.mover.database().begin(Dialect::ReadsItsWrites);
        let mut step = self.advance(&transaction).await?;
        while let Step::Occupied = step {
            step = self.advance(&transaction).await?;
        }
        Ok(())
    }
}

pub async fn dismiss<M: Mover>(mover: M, order: Dismissal) -> Result<(), Fault> {
    let mut registrar = Registrar {
        mover,
        order,
        attempt: Attempt::First,
        refusals: 0,
        eviction: Eviction::default(),
    };
    registrar.run().await
}

struct Register<'a> {
    tags: &'a [Boundary],
    history: &'a [Boundary],
    localities: &'a [Boundary],
    logs: &'a [Boundary],
}

impl Register<'_> {
    fn unused_locality(&self, server: Id) -> Result<Option<Bytes>, Fault> {
        let badges = self.tags.iter().map(Badge::try_from);
        let badges: Vec<Badge> = badges.collect::<Result<_, _>>()?;
        let (own, others): (Vec<Badge>, Vec<Badge>) =
            badges.into_iter().partition(|badge| badge.server == server);
        let history = self.history.iter().map(|row| decode_tag(&row.value));
        let history: Vec<Tag> = history.collect::<Result<_, _>>()?;
        let logs = self.logs.iter().map(|row| {
            let datacenter = datacenter_in(LOG_DATACENTERS, row);
            let mut known = self.localities.iter();
            known
                .find(|row| datacenter_in(TAG_LOCALITIES, row) == datacenter)
                .map_or(Ok(Locality(0)), |row| decode_locality(&row.value))
        });
        let logs: Vec<Locality> = logs.collect::<Result<_, _>>()?;
        let used: BTreeSet<Locality> = others
            .iter()
            .map(|badge| badge.tag)
            .chain(history)
            .map(|tag| tag.locality)
            .chain(logs)
            .collect();
        let own = own.first().map(|badge| badge.tag.locality);
        let unused = own.filter(|own| *own >= Locality(0) && !used.contains(own));
        let known = self.localities.iter();
        let known = known.map(|row| Ok((decode_locality(&row.value)?, row.key.clone())));
        let known: Vec<(Locality, Bytes)> = known.collect::<Result<_, Fault>>()?;
        let mut known = known.into_iter();
        Ok(known
            .find(|(locality, _)| Some(*locality) == unused)
            .map(|(_, key)| key))
    }
}
