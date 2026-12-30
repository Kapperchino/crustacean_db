use std::{ffi::CStr, rc::Rc};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, mutation::Mutation, tag::Locality, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};
use crustacean_storage_server::{
    delivery::{Delivery, Origin, Recipient, Scope},
    estate::{Lot, Tenancy},
    feed_change::{FeedKeeper, FeedOrder, Known},
    feed_copy::{Custody, Extent},
    foresight::{Backing, Foresight},
    shard_assignment::{Cause, Reassignment},
    tenant_span::first_tenant_from,
    updater::{Assignment, Contents, Epochs, Keeper, Method, Role, TagOwner},
};
use crustacean_tenancy::{entry::TenantEntry, stored::stored};
use crustacean_wire::{interface::proxy::MutationRecord, uid::Uid};

use super::{
    feed_service::FIRST,
    feed_store::{Announced, Entry, Feed, Origin as FeedOrigin},
    ledger::Count,
    letters::Letter,
    rows::{self, Book, Flag},
    server::{Server, Skip},
    state::Arrival,
    tenants::StoredTenant,
    vault::{Change, Destination},
};

const BOUNDARIES: &[u8] = b"\xff\xff/serverKeys/";
const SERVER_TAGS: &[u8] = b"\xff\xff/serverTag/";
const FEEDS: &[u8] = b"\xff\xff\x02/feed/";
const TENANTS: &[u8] = b"\xff\xff/tenant/map/";
const ANONYMOUS_SHARD: Uid = Uid {
    first: 0x666666,
    second: 0x88888888,
};
const EMPTY_SHARD: u64 = 0x2222222;
const PROTOCOL_BYTES: usize = 8;

pub struct Amendment<'a, H: Host> {
    pub server: &'a Server<H>,
    pub letter: &'a Letter,
    pub foresight: &'a Foresight,
    pub origin: Origin,
}

type Plot = Lot<Arrival, std::convert::Infallible>;

fn assigned(custody: Custody, contents: Contents, shard: Uid) -> Assignment {
    Assignment {
        custody,
        contents,
        method: Method::Logical,
        movement: [shard.first, shard.second],
    }
}

fn read_assignment(value: &[u8]) -> Option<Assignment> {
    let nobody = Uid::default();
    match value {
        b"" | b"0" => Some(assigned(Custody::Leaving, Contents::Fetched, nobody)),
        b"1" => Some(assigned(Custody::Kept, Contents::Fetched, ANONYMOUS_SHARD)),
        b"3" => Some(assigned(Custody::Kept, Contents::Empty, ANONYMOUS_SHARD)),
        versioned => {
            let shard = rows::read_identity(versioned.get(PROTOCOL_BYTES..)?)?;
            Some(match shard.second {
                0 => assigned(Custody::Leaving, Contents::Fetched, shard),
                EMPTY_SHARD => assigned(Custody::Kept, Contents::Empty, shard),
                _ => assigned(Custody::Kept, Contents::Fetched, shard),
            })
        }
    }
}

impl<H: Host> Amendment<'_, H> {
    fn host(&self) -> &H {
        &self.server.state.host
    }

    fn deliver(&self, plot: &Plot, mutation: Mutation, version: Version) -> Result<(), Fault> {
        let recipient = match &plot.shard.tenancy {
            Tenancy::Unassigned => Recipient::Unassigned,
            Tenancy::Readable => Recipient::Readable,
            Tenancy::Arriving(arriving) => Recipient::Arriving {
                phase: arriving.phase(),
                fetched: arriving.fetched(),
            },
            Tenancy::MovingIn(never) => match *never {},
        };
        let scope = match mutation {
            Mutation::ClearRange(_) => Scope::Range,
            Mutation::Set { .. } | Mutation::Atomic { .. } => Scope::Key,
        };
        if (recipient, scope) == (Recipient::Unassigned, Scope::Key) {
            self.host().report(
                Event::error(c"DeliveredToNotAssigned")
                    .detail(c"Version", version.0)
                    .detail(c"Mutation", &self.letter.change),
            );
        }
        let delivery = recipient.accept(scope, self.origin, version)?;
        match (&plot.shard.tenancy, delivery) {
            (Tenancy::Arriving(arriving), Delivery::Save) => {
                self.count_overhead();
                let letter = match &mutation {
                    Mutation::ClearRange(part) => Letter::clearing(part),
                    Mutation::Set { .. } | Mutation::Atomic { .. } => self.letter.clone(),
                };
                arriving.withhold(version, Default::default, |update| {
                    update.borrow_mut().push(letter);
                })
            }
            (Tenancy::Arriving(_), Delivery::Apply) => {
                self.count_overhead();
                self.take(plot, mutation, version)
            }
            (_, Delivery::Apply) => self.take(plot, mutation, version),
            (Tenancy::Arriving(_), Delivery::Discard) => {
                self.count_overhead();
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn count_overhead(&self) {
        let ledger = &self.server.state.vault.ledger;
        ledger.add(Count::LogicalBytesMoveInOverhead, self.letter.payload());
    }

    fn take(&self, plot: &Plot, mutation: Mutation, version: Version) -> Result<(), Fault> {
        let state = &self.server.state;
        let memory = &state.vault.memory;
        memory.open(version);
        let end = plot.shard.range.end();
        let effect = self.foresight.effect(mutation, &memory.window(), end)?;
        match self.origin {
            Origin::Log => state.follow_feeds(version, &effect),
            Origin::Fetch => {}
        }
        state.apply(version, effect);
        Ok(())
    }

    fn record(&self, version: Version, change: &Change) {
        let vault = &self.server.state.vault;
        vault.put(Destination::Journal(version), change);
    }

    fn latest(&self) -> Version {
        self.server.state.vault.memory.latest()
    }

    fn rollback(&self, epochs: &Epochs, event: Event) {
        self.host().report(
            event
                .detail(c"FromVersion", epochs.from.0)
                .detail(c"ToVersion", epochs.to.0)
                .detail(c"AtVersion", epochs.at.0)
                .detail(c"RestoredVersion", epochs.restored.0)
                .detail(c"StorageVersion", self.server.state.versions.oldest.get().0),
        );
    }

    fn removed(&self, reason: &'static str) -> Event {
        Event::info(c"StorageServerWorkerRemoved").detail(c"Reason", reason)
    }

    fn tagged(&self) -> Option<Uid> {
        let key = self.letter.change.first.strip_prefix(SERVER_TAGS)?;
        rows::read_identity(key)
    }
}

fn tenant_bound(key: &Bytes) -> Result<&[u8], Fault> {
    key.strip_prefix(TENANTS)
        .ok_or_else(|| Fault::violated("tenants are cleared within their map"))
}

impl<H: Host> Keeper for Amendment<'_, H> {
    fn role(&self) -> Role {
        Role::Serving
    }

    fn boundaries(&self) -> &[u8] {
        &self.server.boundaries
    }

    fn start_version(&self, version: Version) {
        self.server.state.vault.memory.window_mut().advance(version);
    }

    fn apply(&self, version: Version) -> Result<(), Fault> {
        let ground = &self.server.state.ground;
        match self.letter.mutation()? {
            Mutation::ClearRange(range) if range.is_empty() => Ok(()),
            Mutation::ClearRange(range) => {
                let plots = ground.within(&range);
                plots.iter().try_for_each(|plot| {
                    let part = range.since(plot.range.begin()).until(plot.range.end());
                    self.deliver(plot, Mutation::ClearRange(part), version)
                })
            }
            mutation => {
                let plot = ground.at(&self.letter.change.first);
                let plot = plot.ok_or_else(|| Fault::violated("every key lies in a shard"))?;
                self.deliver(&plot, mutation, version)
            }
        }
    }

    fn report(&self, version: Version) {
        self.host().report(
            Event::new(Severity::Verbose, c"SSPrivateMutation")
                .detail(c"Mutation", &self.letter.change)
                .detail(c"Version", version.0),
        );
    }

    fn cache(&self, _: &KeyRange) {}

    fn change_checkpoint(&self, _: Version) -> Result<(), Fault> {
        Ok(())
    }

    fn assignment(&self) -> Result<Assignment, Fault> {
        read_assignment(&self.letter.change.second)
            .ok_or_else(|| Fault::violated("an assignment names its shard"))
    }

    fn assign(
        &self,
        range: &KeyRange,
        assignment: &Assignment,
        version: Version,
    ) -> Result<(), Fault> {
        let state = &self.server.state;
        let flag = match assignment.custody {
            Custody::Kept => Flag::Set,
            Custody::Leaving => Flag::Unset,
        };
        state.mark(Book::Assigned, range, flag);
        self.server.reeve.reassign(
            range,
            &Reassignment {
                custody: assignment.custody,
                cause: match assignment.contents {
                    Contents::Fetched => Cause::Update,
                    Contents::Empty => Cause::Empty,
                },
                version,
                founded: state.versions.initial.get(),
            },
        )
    }

    fn report_rollback(&self, epochs: &Epochs) -> Result<(), Fault> {
        self.rollback(epochs, Event::new(Severity::Warning, c"Rollback"));
        match epochs.to >= self.server.state.versions.oldest.get() {
            true => Ok(()),
            false => Err(Fault::violated("no durable version is rolled back")),
        }
    }

    fn report_skipped_rollback(&self, epochs: &Epochs) {
        self.rollback(epochs, Event::new(Severity::Verbose, c"RollbackSkip"));
    }

    fn end_epoch(&self, epochs: &Epochs) {
        let feeds = &self.server.state.feeds;
        feeds.every().iter().for_each(|feed| {
            if feed.custody() == Custody::Kept && epochs.at < feed.stopped() {
                let change = self.letter.change.clone();
                feed.append(Entry {
                    version: epochs.at,
                    committed: epochs.to,
                    mutations: vec![MutationRecord {
                        kind: change.kind.0,
                        first: change.first,
                        second: change.second,
                    }],
                });
                feeds.note(&feed.id);
            }
        });
        self.server.reading.skips.borrow_mut().push_back(Skip {
            at: epochs.to,
            versions: epochs.at.0 - epochs.to.0,
        });
    }

    fn report_kill(&self) {
        self.host().report(self.removed("KillStorage"));
    }

    fn tag_owner(&self) -> TagOwner {
        match self.tagged() == Some(self.server.id) {
            true => TagOwner::Itself,
            false => TagOwner::Stranger,
        }
    }

    fn report_lost_tag(&self) {
        let is_own = self.tag_owner() == TagOwner::Itself;
        self.host().report(
            self.removed("ServerTag")
                .detail(c"MutationType", self.letter.change.kind.name())
                .detail(c"TagMatches", i64::from(is_own))
                .detail(c"IsTSS", 0_i64),
        );
    }

    fn reboot_after(&self, version: Version) {
        let versions = &self.server.state.versions;
        versions.reboots_after.set(version);
        self.host().report(
            Event::info(c"RebootWhenDurableSet")
                .detail(c"DurableVersion", versions.durable.get().0)
                .detail(c"RebootAfterDurableVersion", version.0),
        );
    }

    fn change_locality(&self) {
        let value = &self.letter.change.second;
        if let Some(locality) = value.first() {
            let locality = Locality(*locality as i8);
            self.server.reading.primary.set(locality);
        }
        let row = Change::Set {
            key: Bytes::from_static(rows::PRIMARY_LOCALITY),
            value: value.clone(),
        };
        self.record(self.latest(), &row);
    }

    fn insert_tenant(&self, version: Version) -> Result<(), Fault> {
        let entry: TenantEntry = stored(&self.letter.change.second)?;
        let row = StoredTenant { latch: entry.latch }.encoded();
        let state = &self.server.state;
        state.tenants.insert(version, entry.id, entry.latch);
        let key = Book::Tenants.row(&entry.prefix());
        self.record(version, &Change::Set { key, value: row });
        self.host().report(
            Event::info(c"InsertTenant")
                .detail(c"Tenant", entry.id)
                .detail(c"Version", version.0),
        );
        Ok(())
    }

    fn clear_tenants(&self, version: Version) -> Result<(), Fault> {
        let change = &self.letter.change;
        let (first, last) = (tenant_bound(&change.first)?, tenant_bound(&change.second)?);
        let state = &self.server.state;
        let (first, end) = (first_tenant_from(first), first_tenant_from(last));
        let end = end.unwrap_or(i64::MAX);
        let current = state.tenants.current().into_iter();
        let cleared = current.map(|(tenant, _)| tenant);
        let cleared = cleared.filter(|tenant| first.is_some_and(|first| first <= *tenant));
        cleared.filter(|tenant| *tenant < end).for_each(|tenant| {
            self.host().report(
                Event::info(c"EraseTenant")
                    .detail(c"TenantID", tenant)
                    .detail(c"Version", version.0),
            );
            state.tenants.remove(version, tenant);
        });
        let range = KeyRange::new(
            Book::Tenants.row(&Bytes::copy_from_slice(tenant_bound(&change.first)?)),
            Book::Tenants.row(&Bytes::copy_from_slice(last)),
        );
        self.record(version, &Change::Clear(range.map_err(Fault::genuine)?));
        Ok(())
    }

    fn expect_itself(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn join_partner(&self) -> Result<(), Fault> {
        Err(self
            .server
            .unsupported("a testing storage server as partner"))
    }

    fn leave_partner(&self) {}

    fn start_quarantine(&self) {}

    fn report_quarantine_end(&self) {}

    fn construct_data(&self) -> Result<(), Fault> {
        Err(Fault::violated("no data is generated"))
    }
}

impl<H: Host> Amendment<'_, H> {
    fn feed_id(&self) -> Bytes {
        self.letter.change.first.slice(FEEDS.len()..)
    }

    fn known_feed(&self) -> Rc<Feed<H>> {
        let known = self.server.state.feeds.find(&self.feed_id());
        known.expect("a changed feed is known")
    }

    fn describe_feed(&self, name: &'static CStr, version: Version) {
        let feed = self.known_feed();
        self.host().report(
            Event::new(Severity::Debug, name)
                .detail(c"FeedID", &feed.id)
                .detail(c"Range", &feed.range)
                .detail(c"Version", version.0),
        );
    }
}

impl<H: Host> FeedKeeper for Amendment<'_, H> {
    fn feed_order(&self, version: Version) -> Result<FeedOrder, Fault> {
        let Announced { range, order } = Announced::decode(&self.letter.change.second)?;
        self.host().report(
            Event::new(Severity::Debug, c"ChangeFeedPrivateMutation")
                .detail(c"FeedID", self.feed_id())
                .detail(c"Range", &range)
                .detail(c"Version", version.0)
                .detail(c"PopVersion", order.popped.map_or(0, |popped| popped.0))
                .detail(c"Status", i64::from(order.status as u32)),
        );
        Ok(order)
    }

    fn feed(&self) -> Option<Known> {
        let feed = self.server.state.feeds.find(&self.feed_id());
        feed.map(|feed| Known {
            emptied: feed.emptied(),
            stored: Some(feed.progress().stored).filter(|stored| *stored != Version::NONE),
            stopped: feed.stopped(),
            standing: feed.standing(),
        })
    }

    fn create_feed(&self, emptied: Version, version: Version) {
        let announced = Announced::decode(&self.letter.change.second);
        let Announced { range, .. } = announced.expect("the order of the feed was read");
        self.host().report(
            Event::new(Severity::Debug, c"AddingChangeFeed")
                .detail(c"FeedID", self.feed_id())
                .detail(c"Range", &range)
                .detail(c"EmptyVersion", emptied.0),
        );
        self.server.state.feeds.add(FeedOrigin {
            id: self.feed_id(),
            range,
            emptied,
            stopped: Version::LAST,
            created: version,
        });
    }

    fn revive_feed(&self, version: Version) {
        self.describe_feed(c"ResetChangeFeedInfoFromPrivateMutation", version);
        self.known_feed().revive();
    }

    fn date_feed(&self, version: Version) {
        self.known_feed().date(version);
    }

    fn pop_feed(&self, popped: Version) {
        let feed = self.known_feed();
        feed.empty(popped.previous());
        if feed.progress().stored != Version::NONE {
            let ledger = &self.server.state.vault.ledger;
            ledger.count(Count::KvSystemClearRanges);
        }
    }

    fn forget_stored_feed(&self) {
        self.known_feed().forget_stored();
    }

    fn report_created_feed(&self, version: Version) {
        self.describe_feed(c"CreatingChangeFeed", version);
    }

    fn stop_feed(&self, version: Version) {
        self.describe_feed(c"StoppingChangeFeed", version);
        self.known_feed().stop(version);
    }

    fn destroy_feed(&self, version: Version) {
        self.describe_feed(c"DestroyingChangeFeed", version);
        let feed = self.known_feed();
        let cleanup = self.server.state.forget_feed(&feed.id, version);
        feed.destroy(version);
        self.server.state.feeds.clean_up_at(&feed.id, cleanup);
    }

    fn announce_destroyed_feed(&self) {
        self.server.state.feeds.announce_destroyed(&self.feed_id());
    }

    fn record_feed(&self, cleared: Option<Version>) {
        let feed = self.known_feed();
        let version = self.server.state.record_feed(&feed);
        cleared.into_iter().for_each(|end| {
            let extent = Extent { begin: FIRST, end };
            self.server.state.clear_feed(version, &feed.id, extent);
        });
    }
}

pub fn assigns(value: &[u8]) -> bool {
    let assignment = read_assignment(value);
    assignment.is_some_and(|assignment| assignment.custody == Custody::Kept)
}

pub fn shards_of(id: Uid) -> Vec<u8> {
    boundaries(id)[1..].to_vec()
}

pub fn boundaries(id: Uid) -> Rc<[u8]> {
    [BOUNDARIES, &rows::identity(id), b"/"].concat().into()
}
