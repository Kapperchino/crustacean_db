use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::fault::Fault;

use crate::{
    feed_change::{FeedKeeper, change_feed},
    feed_copy::Custody,
};

const PRIVATE: &[u8] = b"\xff\xff";
const CACHED_RANGES: &[u8] = b"\xff\xff/storageCache/";
const CHECKPOINTS: &[u8] = b"\xff\xff/checkpoint/";
const LAST_EPOCH_END: &[u8] = b"\xff\xff/globals/lastEpochEnd";
const KILL_STORAGE: &[u8] = b"\xff\xff/globals/killStorage";
const SERVER_TAGS: &[u8] = b"\xff\xff/serverTag/";
const REBOOT_WHEN_DURABLE: &[u8] = b"\xff\xff/globals/rebootWhenDurable";
const PRIMARY_LOCALITY: &[u8] = b"\xff\xff/globals/primaryLocality";
const CHANGE_FEEDS: &[u8] = b"\xff\xff\x02/feed/";
const TENANTS: &[u8] = b"\xff\xff/tenant/map/";
const TESTING_PARTNERS: &[u8] = b"\xff\xff/tss/";
const TESTING_QUARANTINES: &[u8] = b"\xff\xff/tssQ/";
const CONSTRUCTED_DATA: &[u8] = b"\xff\xff/globals/constructData";
const CHECKSUM: &[u8] = b"\xff\xff/accumulativeChecksum";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Set,
    Clear,
    Other,
}

#[derive(Clone, Copy, Debug)]
pub struct Mutation<'a> {
    pub kind: Kind,
    pub key: &'a [u8],
    pub value: &'a [u8],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Contents {
    Fetched,
    Empty,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    Logical,
    Physical,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Assignment {
    pub custody: Custody,
    pub contents: Contents,
    pub method: Method,
    pub movement: [u64; 2],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Serving,
    Testing,
    Quarantined,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TagOwner {
    Itself,
    Partner,
    Stranger,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Epochs {
    pub from: Version,
    pub to: Version,
    pub at: Version,
    pub restored: Version,
}

pub trait Keeper: FeedKeeper {
    fn role(&self) -> Role;
    fn boundaries(&self) -> &[u8];
    fn start_version(&self, version: Version);
    fn apply(&self, version: Version) -> Result<(), Fault>;
    fn report(&self, version: Version);
    fn cache(&self, range: &KeyRange);
    fn change_checkpoint(&self, version: Version) -> Result<(), Fault>;
    fn assignment(&self) -> Result<Assignment, Fault>;
    fn assign(
        &self,
        range: &KeyRange,
        assignment: &Assignment,
        version: Version,
    ) -> Result<(), Fault>;
    fn report_rollback(&self, epochs: &Epochs) -> Result<(), Fault>;
    fn report_skipped_rollback(&self, epochs: &Epochs);
    fn end_epoch(&self, epochs: &Epochs);
    fn report_kill(&self);
    fn tag_owner(&self) -> TagOwner;
    fn report_lost_tag(&self);
    fn reboot_after(&self, version: Version);
    fn change_locality(&self);
    fn insert_tenant(&self, version: Version) -> Result<(), Fault>;
    fn clear_tenants(&self, version: Version) -> Result<(), Fault>;
    fn expect_itself(&self) -> Result<(), Fault>;
    fn join_partner(&self) -> Result<(), Fault>;
    fn leave_partner(&self);
    fn start_quarantine(&self);
    fn report_quarantine_end(&self);
    fn construct_data(&self) -> Result<(), Fault>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Order {
    Apply,
    CacheRange,
    Checkpoint,
    Private(Subject),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Subject {
    EpochEnd,
    Kill,
    ServerTag,
    Reboot,
    Locality,
    ChangeFeed,
    Tenant,
    Partner,
    Quarantine,
    ConstructedData,
    Checksum,
    Other,
}

impl Order {
    fn new(mutation: &Mutation) -> Self {
        let starts = |prefix| mutation.key.starts_with(prefix);
        match mutation.kind {
            _ if !starts(PRIVATE) => Self::Apply,
            Kind::Set if starts(CACHED_RANGES) => Self::CacheRange,
            Kind::Set if starts(CHECKPOINTS) => Self::Checkpoint,
            _ => Self::Private(Subject::new(mutation)),
        }
    }
}

impl Subject {
    fn new(mutation: &Mutation) -> Self {
        let starts = |prefix| mutation.key.starts_with(prefix);
        match (mutation.kind, mutation.key) {
            (Kind::Set, LAST_EPOCH_END) => Self::EpochEnd,
            (Kind::Set, KILL_STORAGE) => Self::Kill,
            (Kind::Set, REBOOT_WHEN_DURABLE) => Self::Reboot,
            (Kind::Set, PRIMARY_LOCALITY) => Self::Locality,
            (Kind::Set, CHECKSUM) => Self::Checksum,
            (Kind::Set, _) if starts(CHANGE_FEEDS) => Self::ChangeFeed,
            (Kind::Set | Kind::Clear, _) if starts(SERVER_TAGS) => Self::ServerTag,
            (Kind::Set | Kind::Clear, _) if starts(TENANTS) => Self::Tenant,
            (Kind::Set | Kind::Clear, _) if starts(TESTING_PARTNERS) => Self::Partner,
            (Kind::Set | Kind::Clear, _) if starts(TESTING_QUARANTINES) => Self::Quarantine,
            _ if starts(CONSTRUCTED_DATA) => Self::ConstructedData,
            _ => Self::Other,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Shard {
    Settled,
    Starting {
        begin: Bytes,
        assignment: Assignment,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Cache {
    Settled,
    Starting(Bytes),
}

#[derive(Debug)]
pub struct Updater {
    current: Version,
    from: Version,
    restored: Version,
    shard: Shard,
    cache: Cache,
}

impl Updater {
    pub fn new(from: Version, restored: Version) -> Self {
        Self {
            current: from,
            from,
            restored,
            shard: Shard::Settled,
            cache: Cache::Settled,
        }
    }

    pub fn version(&self) -> Version {
        self.current
    }

    pub fn apply(
        &mut self,
        keeper: &impl Keeper,
        mutation: &Mutation,
        version: Version,
    ) -> Result<(), Fault> {
        self.advance(keeper, version);
        match Order::new(mutation) {
            Order::Apply => keeper.apply(version),
            Order::CacheRange => self.cache_range(keeper, mutation),
            Order::Checkpoint => keeper.change_checkpoint(version),
            Order::Private(subject) => {
                keeper.report(version);
                self.apply_private(keeper, mutation, subject)
            }
        }
    }

    fn advance(&mut self, keeper: &impl Keeper, version: Version) {
        if self.current != version {
            self.from = self.current;
            self.current = version;
            keeper.start_version(version);
        }
    }

    fn cache_range(&mut self, keeper: &impl Keeper, mutation: &Mutation) -> Result<(), Fault> {
        let boundary = Bytes::copy_from_slice(&mutation.key[CACHED_RANGES.len()..]);
        match &self.cache {
            Cache::Starting(begin) => {
                keeper.cache(&range(begin.clone(), boundary)?);
                self.shard = Shard::Settled;
            }
            Cache::Settled => self.cache = Cache::Starting(boundary),
        }
        Ok(())
    }

    fn apply_private(
        &mut self,
        keeper: &impl Keeper,
        mutation: &Mutation,
        subject: Subject,
    ) -> Result<(), Fault> {
        let boundary = Some(mutation)
            .filter(|mutation| mutation.kind == Kind::Set)
            .and_then(|mutation| mutation.key.strip_prefix(keeper.boundaries()))
            .map(Bytes::copy_from_slice);
        match (std::mem::replace(&mut self.shard, Shard::Settled), boundary) {
            (Shard::Starting { begin, assignment }, Some(end)) => {
                self.assign(keeper, &range(begin, end)?, &assignment)
            }
            (Shard::Starting { .. }, None) => {
                Err(Fault::violated("a shard change ends with its last key"))
            }
            (Shard::Settled, Some(begin)) => {
                let assignment = keeper.assignment()?;
                self.shard = Shard::Starting { begin, assignment };
                Ok(())
            }
            (Shard::Settled, None) => self.apply_subject(keeper, mutation, subject),
        }
    }

    fn assign(
        &self,
        keeper: &impl Keeper,
        range: &KeyRange,
        assignment: &Assignment,
    ) -> Result<(), Fault> {
        match keeper.role() {
            Role::Quarantined => Ok(()),
            Role::Serving | Role::Testing => {
                keeper.assign(range, assignment, Version(self.current.0 - 1))
            }
        }
    }

    fn apply_subject(
        &self,
        keeper: &impl Keeper,
        mutation: &Mutation,
        subject: Subject,
    ) -> Result<(), Fault> {
        match subject {
            Subject::EpochEnd => self.end_epoch(keeper, mutation),
            Subject::Kill => {
                keeper.report_kill();
                Err(Fault::genuine(ErrorCode::WORKER_REMOVED))
            }
            Subject::ServerTag => change_tag(keeper, mutation.kind),
            Subject::Reboot => {
                keeper.reboot_after(self.current);
                Ok(())
            }
            Subject::Locality => {
                keeper.change_locality();
                Ok(())
            }
            Subject::ChangeFeed => change_feed(keeper, self.current),
            Subject::Tenant => match mutation.kind {
                Kind::Set => keeper.insert_tenant(self.current),
                Kind::Clear | Kind::Other => keeper.clear_tenants(self.current),
            },
            Subject::Partner => change_partner(keeper, mutation.kind),
            Subject::Quarantine => change_quarantine(keeper, mutation.kind),
            Subject::ConstructedData => keeper.construct_data(),
            Subject::Checksum => Ok(()),
            Subject::Other => Err(Fault::violated("a private mutation has a known meaning")),
        }
    }

    fn end_epoch(&self, keeper: &impl Keeper, mutation: &Mutation) -> Result<(), Fault> {
        let to = <[u8; 8]>::try_from(mutation.value)
            .map_err(|_| Fault::violated("an epoch ends at a version"))?;
        let epochs = Epochs {
            from: self.from,
            to: Version(i64::from_le_bytes(to)),
            at: self.current,
            restored: self.restored,
        };
        match epochs.restored < epochs.to && epochs.to < epochs.from {
            true => {
                keeper.report_rollback(&epochs)?;
                Err(Fault::genuine(ErrorCode::PLEASE_REBOOT))
            }
            false => {
                keeper.report_skipped_rollback(&epochs);
                keeper.end_epoch(&epochs);
                Ok(())
            }
        }
    }
}

fn range(begin: Bytes, end: Bytes) -> Result<KeyRange, Fault> {
    KeyRange::new(begin, end).map_err(Fault::genuine)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TagChange {
    Lost,
    LostPartner,
    Unrelated,
}

impl TagChange {
    fn new(kind: Kind, role: Role, owner: TagOwner) -> Self {
        match (kind, role, owner) {
            (Kind::Set, Role::Serving, TagOwner::Itself) => Self::Unrelated,
            (Kind::Set, Role::Testing | Role::Quarantined, TagOwner::Partner) => Self::Unrelated,
            (Kind::Set, _, _) => Self::Lost,
            (_, Role::Serving | Role::Testing, TagOwner::Itself) => Self::Lost,
            (_, Role::Testing | Role::Quarantined, TagOwner::Partner) => Self::Lost,
            (_, Role::Serving, TagOwner::Partner) => Self::LostPartner,
            (_, Role::Quarantined, TagOwner::Itself) | (_, _, TagOwner::Stranger) => {
                Self::Unrelated
            }
        }
    }
}

fn change_tag(keeper: &impl Keeper, kind: Kind) -> Result<(), Fault> {
    match TagChange::new(kind, keeper.role(), keeper.tag_owner()) {
        TagChange::Unrelated => Ok(()),
        TagChange::LostPartner => {
            keeper.leave_partner();
            Ok(())
        }
        TagChange::Lost => {
            keeper.report_lost_tag();
            Err(Fault::genuine(ErrorCode::WORKER_REMOVED))
        }
    }
}

fn change_partner(keeper: &impl Keeper, kind: Kind) -> Result<(), Fault> {
    match (keeper.role(), kind) {
        (Role::Testing | Role::Quarantined, _) => Ok(()),
        (Role::Serving, Kind::Set) => {
            keeper.expect_itself()?;
            keeper.join_partner()
        }
        (Role::Serving, Kind::Clear | Kind::Other) => {
            keeper.expect_itself()?;
            keeper.leave_partner();
            Ok(())
        }
    }
}

fn change_quarantine(keeper: &impl Keeper, kind: Kind) -> Result<(), Fault> {
    match (keeper.role(), kind) {
        (Role::Serving, _) => Ok(()),
        (Role::Testing | Role::Quarantined, Kind::Set) => {
            keeper.expect_itself()?;
            keeper.start_quarantine();
            Ok(())
        }
        (Role::Testing | Role::Quarantined, Kind::Clear | Kind::Other) => {
            keeper.expect_itself()?;
            keeper.report_quarantine_end();
            Err(Fault::genuine(ErrorCode::WORKER_REMOVED))
        }
    }
}
