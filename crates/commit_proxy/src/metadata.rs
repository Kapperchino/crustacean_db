use std::{cell::OnceCell, collections::BTreeMap, ffi::CStr, iter::once};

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
};

use crate::{
    backups::BackupRange,
    catalog::{Caching, Catalog},
    change::Change,
    fields::Fields,
    outbox::{Announce, Assignment, Audience, Notice, Outbox, private},
    rejoin::FormerTag,
    server::{Roster, TaggedServer, decode_tag, listing_key, roster, tag_of},
    shards::{HolderTags, Holders, Placement},
    system::{
        BACKUP_RANGES, CACHED_RANGES, CLIENT_INFO, CONFIGURATION, COORDINATORS, DATABASE_END,
        DATABASE_LOCKED, KILL_STORAGE, LAST_EPOCH_END, LOCALITIES, METACLUSTER_REGISTRATION,
        METADATA_VERSION, MUST_CONTAIN_SYSTEM_MUTATIONS, PREVIOUS_COORDINATORS, QUARANTINE,
        RESTORE_ADDED_PREFIXES, RESTORE_BEGINS, RESTORE_ENDS, RESTORE_REMOVED_PREFIXES,
        RESTORE_VERSIONS, SERVER_KEYS, SERVER_LISTINGS, SERVER_TAG_HISTORY, SERVER_TAGS, SHARDS,
        Subspace, TENANTS, TEST_STATE, TWINS, VERSION_EPOCH, WRITE_RECOVERY, covers, is_system,
        single_key,
    },
    tenants::{TenantIds, first_id},
    topic::{MEMBERSHIP, Topic},
    uid::Uid,
    world::{Contact, Delivery, Occurrence, Restore, Restores, World},
};

const SINGLE_KEYS: [&[u8]; 6] = [
    PREVIOUS_COORDINATORS,
    COORDINATORS,
    DATABASE_LOCKED,
    METADATA_VERSION,
    MUST_CONTAIN_SYSTEM_MUTATIONS,
    WRITE_RECOVERY,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Occasion {
    Recovery,
    Commit { retiring_at: Option<Version> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Applied,
    Reconfigured,
}

pub trait Attendant {
    fn retire(&self, tag: Tag, version: Version);
    fn tenant_added(&self, id: i64, name: &[u8]);
    fn tenants_removed(&self, ids: TenantIds);
    fn restores(&self) -> Option<&dyn Restores>;
}

pub enum Viewer<'a, W: World> {
    Proxy {
        catalog: &'a mut Catalog<W>,
        attendant: &'a dyn Attendant,
        version: Version,
    },
    Resolver(&'a mut dyn Placement),
    Master,
}

impl<W: World> Viewer<'_, W> {
    fn placement(&mut self) -> Option<&mut dyn Placement> {
        match self {
            Self::Proxy { catalog, .. } => Some(&mut catalog.shards),
            Self::Resolver(placement) => Some(*placement),
            Self::Master => None,
        }
    }

    fn restores(&self) -> Option<&dyn Restores> {
        match self {
            Self::Proxy { attendant, .. } => attendant.restores(),
            Self::Resolver(_) | Self::Master => None,
        }
    }

    fn retire(&self, tag: Tag, version: Version) {
        match self {
            Self::Proxy { attendant, .. } => attendant.retire(tag, version),
            Self::Resolver(_) | Self::Master => {}
        }
    }
}

fn after<'k>(prefix: &[u8], key: &'k [u8]) -> &'k [u8] {
    key.get(prefix.len()..).unwrap_or_default()
}

fn number(value: &[u8]) -> Version {
    Version(i64::from_le_bytes(
        *value.first_chunk().expect("a version is 8 bytes long"),
    ))
}

fn range_of(interval: Interval) -> KeyRange {
    KeyRange::new(
        Bytes::copy_from_slice(interval.begin()),
        Bytes::copy_from_slice(interval.end()),
    )
    .expect("an interval is ordered")
}

fn backup_range(world: &impl World, key: &[u8], value: &[u8]) -> Result<BackupRange, ErrorCode> {
    if key.len() < BACKUP_RANGES.prefix().len() + Uid::LEN {
        let failure = Event::error(c"InvalidDecodeKey").by(Reporter::Nobody);
        world.report(failure.detail(c"Key", Bytes::copy_from_slice(key)));
        Err(Fault::violated("a backup range key holds a whole id").code)?;
    }
    BackupRange::decode(key, value)
}

fn anonymous(kind: &'static CStr) -> Event {
    Event::info(kind).by(Reporter::Nobody)
}

struct Pairing {
    original: Uid,
    twin: Uid,
}

pub struct Application<'a, 'v, W: World> {
    world: &'a W,
    occasion: Occasion,
    viewer: Viewer<'v, W>,
    outbox: Option<&'a mut dyn Outbox>,
    outcome: Outcome,
    position: usize,
    roster: OnceCell<Roster>,
    unlisted: Vec<KeyRange>,
    paired: Vec<Pairing>,
    cached: BTreeMap<Bytes, Bytes>,
}

impl<'a, 'v, W: World> Application<'a, 'v, W> {
    pub fn new(
        world: &'a W,
        occasion: Occasion,
        viewer: Viewer<'v, W>,
        outbox: Option<&'a mut dyn Outbox>,
    ) -> Self {
        Self {
            world,
            occasion,
            viewer,
            outbox,
            outcome: Outcome::Applied,
            position: 0,
            roster: OnceCell::new(),
            unlisted: Vec::new(),
            paired: Vec::new(),
            cached: BTreeMap::new(),
        }
    }

    pub fn apply<'m>(
        mut self,
        changes: impl Iterator<Item = Change<'m>>,
    ) -> Result<Outcome, ErrorCode> {
        for (position, change) in changes.enumerate() {
            self.position = position;
            if let Some(outbox) = &mut self.outbox {
                outbox.open();
            }
            if change.first().starts_with(CLIENT_INFO) {
                self.report_change(Occurrence::ClientInfo)?;
            }
            match change {
                Change::Set { key, value } if is_system(key) => self.set(key, value)?,
                Change::Clear(interval) if is_system(interval.end()) => self.clear(interval)?,
                Change::InvertedClear { end, .. } if is_system(end) => {
                    Err(ErrorCode::INVERTED_RANGE)?
                }
                Change::Set { .. }
                | Change::Clear(_)
                | Change::InvertedClear { .. }
                | Change::Update { .. }
                | Change::StampKey { .. }
                | Change::Other { .. } => {}
            }
        }
        self.finish_listings();
        self.finish_twins()?;
        self.finish_cached_ranges()?;
        Ok(self.outcome)
    }

    fn set(&mut self, key: &[u8], value: &[u8]) -> Result<(), ErrorCode> {
        match Topic::of(key) {
            Some(Topic::Shards) => self.set_shard(key, value)?,
            Some(Topic::ServerKeys) => self.set_server_keys(key, value)?,
            Some(Topic::Checkpoints) => self.set_checkpoint(key, value)?,
            Some(Topic::ServerTags) => self.set_server_tag(key, value)?,
            Some(Topic::CachedRanges) => self.set_cached_range(key, value),
            Some(Topic::CacheServers) => {
                let notice = Notice::Privatized(c"SendingPrivatized_CacheTag");
                self.announce(notice, Tag::CACHE, key, value)?;
            }
            Some(Topic::Configuration) => self.configure(key, value)?,
            Some(Topic::Registration) => {
                self.report_change(Occurrence::Registration)?;
                self.register(key, value);
            }
            Some(Topic::ServerListings) => self.set_server_listing(key, value)?,
            Some(Topic::ChangeFeeds) => self.set_change_feed(key, value)?,
            Some(Topic::Twins) => self.set_twin(key, value)?,
            Some(Topic::Quarantine) => self.set_quarantine(key, value)?,
            Some(Topic::RestoreEnds) => self.set_restore_end(key, value),
            Some(Topic::RestoreVersions) => self.set_restore_version(key, value),
            Some(Topic::BackupRanges) => self.set_backup_range(key, value)?,
            Some(Topic::Globals) => self.set_global(key, value)?,
            Some(Topic::MinimumVersion) => {
                let minimum = Event::info(c"MinRequiredCommitVersion")
                    .detail(c"Min", number(value).0)
                    .detail(
                        c"Current",
                        self.retiring_at().map_or(0, |version| version.0),
                    );
                self.move_versions(minimum, key, value);
            }
            Some(Topic::VersionEpoch) => {
                let epoch = Event::info(c"VersionEpoch");
                self.move_versions(epoch.detail(c"Epoch", number(value).0), key, value);
            }
            Some(Topic::Tenants) => self.set_tenant(key, value)?,
            Some(Topic::WriteRecovery) => {
                self.world.report(Event::info(c"WriteRecoveryKeySet"));
                self.keep(key, value);
            }
            Some(Topic::Membership | Topic::Kept) => self.keep(key, value),
            None => {}
        }
        Ok(())
    }

    fn clear(&mut self, interval: Interval) -> Result<(), ErrorCode> {
        self.clear_shards(interval)?;
        self.clear_configuration(interval)?;
        self.clear_server_listings(interval)?;
        self.discard_within(LOCALITIES, interval);
        self.clear_server_tags(interval)?;
        self.clear_tag_history(interval);
        self.clear_restore_ends(interval);
        self.clear_restore_versions(interval)?;
        self.clear_backup_ranges(interval)?;
        self.clear_twins(interval)?;
        self.clear_quarantine(interval)?;
        self.clear_version_epoch(interval)?;
        self.clear_tenants(interval)?;
        self.clear_registration(interval);
        SINGLE_KEYS
            .iter()
            .filter(|key| covers(interval, key))
            .for_each(|key| self.discard_key(key));
        self.discard_within(TEST_STATE, interval);
        Ok(())
    }

    fn keep(&self, key: &[u8], value: &[u8]) {
        match self.occasion {
            Occasion::Recovery => {}
            Occasion::Commit { .. } => self.world.set(key, value),
        }
    }

    fn discard(&self, interval: Interval) {
        match self.occasion {
            Occasion::Recovery => {}
            Occasion::Commit { .. } => self.world.clear(interval),
        }
    }

    fn discard_key(&self, key: &[u8]) {
        self.discard((&KeyRange::single(Bytes::copy_from_slice(key))).into());
    }

    fn discard_within(&self, subspace: Subspace, interval: Interval) {
        if let Some(clip) = subspace.clip(interval) {
            self.discard(clip);
        }
    }

    fn move_versions(&mut self, event: Event, key: &[u8], value: &[u8]) {
        self.world.report(event);
        self.keep(key, value);
        self.outcome = Outcome::Reconfigured;
    }

    fn retiring_at(&self) -> Option<Version> {
        match self.occasion {
            Occasion::Recovery => None,
            Occasion::Commit { retiring_at } => retiring_at,
        }
    }

    fn report_change(&self, occurrence: Occurrence) -> Result<(), ErrorCode> {
        self.world.report_change(self.position, occurrence)
    }

    fn restart(&mut self) -> Result<(), ErrorCode> {
        self.report_change(Occurrence::Restart)?;
        self.outcome = Outcome::Reconfigured;
        Ok(())
    }

    fn announce(
        &mut self,
        notice: Notice,
        tag: Tag,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), ErrorCode> {
        if let Some(outbox) = &mut self.outbox {
            outbox.announce(notice, &Audience::from([tag]), key, value)?;
        }
        Ok(())
    }

    fn retract(&mut self, notice: Notice, tag: Tag, interval: Interval) -> Result<(), ErrorCode> {
        if let Some(outbox) = &mut self.outbox {
            outbox.retract(notice, &Audience::from([tag]), interval)?;
        }
        Ok(())
    }

    fn announced_original(&self, twin: Uid) -> Result<Option<Tag>, ErrorCode> {
        let listing = self
            .outbox
            .as_ref()
            .and_then(|_| self.world.get(&listing_key(twin)));
        let original = self.original_of(listing)?;
        Ok(original.and_then(|original| tag_of(self.world, original)))
    }

    fn original_of(&self, listing: Option<Bytes>) -> Result<Option<Uid>, ErrorCode> {
        let contact = listing.map(|listing| self.world.contact(&listing));
        Ok(contact.transpose()?.and_then(|contact| contact.original()))
    }

    fn roster(&self) -> &Roster {
        self.roster.get_or_init(|| roster(self.world))
    }

    fn every_server(&self) -> Audience {
        self.roster().keys().copied().collect()
    }

    fn configure(&mut self, key: &[u8], value: &[u8]) -> Result<(), ErrorCode> {
        let current = self.world.get(key);
        if current.as_deref() != Some(value) {
            self.report_change(Occurrence::Overwrite {
                previous: current.as_deref(),
                delivery: match self.outbox {
                    Some(_) => Delivery::Sent,
                    None => Delivery::Withheld,
                },
                occasion: self.occasion,
            })?;
            self.outcome = Outcome::Reconfigured;
        }
        self.keep(key, value);
        Ok(())
    }

    fn register(&mut self, key: &[u8], value: &[u8]) {
        let current = self.world.get(key);
        self.keep(key, value);
        if current.as_deref() != Some(value) {
            self.outcome = Outcome::Reconfigured;
        }
    }

    fn set_shard(&mut self, key: &[u8], value: &[u8]) -> Result<(), ErrorCode> {
        let begin = after(SHARDS.prefix(), key);
        self.keep(key, value);
        if let Some(placement) = self.viewer.placement().filter(|_| begin != DATABASE_END) {
            let roster = || self.roster.get_or_init(|| roster(self.world));
            match Holders::decode(value, roster) {
                Ok(holders) => placement.assign(begin, holders)?,
                Err(tags) => self.reject_holders(&tags)?,
            }
        }
        Ok(())
    }

    fn reject_holders(&self, tags: &HolderTags) -> Result<(), ErrorCode> {
        let tagged = |event: Event, tag: &Tag| {
            let event = event.by(Reporter::Nobody);
            event.detail(c"Tag", tag.to_string())
        };
        let events = match self.occasion {
            Occasion::Recovery => {
                let unowned = |tag: &&Tag| !self.roster().contains_key(*tag);
                let source = tags.sources.iter().find(unowned);
                let destination = tags.destinations.iter().find(unowned);
                let source =
                    source.map(|tag| tagged(Event::error(c"AttemptedToDecodeMissingSrcTag"), tag));
                let destination = destination
                    .map(|tag| tagged(Event::error(c"AttemptedToDecodeMissingDestTag"), tag));
                Vec::from_iter(source.or(destination))
            }
            Occasion::Commit { .. } => {
                let failure = Event::error(c"AttemptedToDecodeMissingTag").by(Reporter::Nobody);
                let known = TaggedServer::within(self.world, SERVER_TAGS.interval());
                let known = known.iter().map(|server| {
                    tagged(Event::info(c"TagUIDMap"), &server.tag)
                        .detail(c"UID", server.id.to_string())
                });
                let sources = tags.sources.iter();
                let destinations = tags.destinations.iter();
                once(failure)
                    .chain(known)
                    .chain(sources.map(|tag| tagged(Event::info(c"SrcTag"), tag)))
                    .chain(destinations.map(|tag| tagged(Event::info(c"DestTag"), tag)))
                    .collect()
            }
        };
        events
            .into_iter()
            .for_each(|event| self.world.report(event));
        Err(Fault::violated("every tag of a team is known").code)
    }

    fn set_server_keys(&mut self, key: &[u8], value: &[u8]) -> Result<(), ErrorCode> {
        if let Some(outbox) = &mut self.outbox {
            let server = Uid::leading(after(SERVER_KEYS, key));
            let tag = tag_of(self.world, server)
                .ok_or_else(|| Fault::violated("a server that holds keys has a tag").code)?;
            let notice = Notice::ServerKeys {
                server,
                position: self.position,
            };
            outbox.announce(notice, &Audience::from([tag]), key, value)?;
        }
        Ok(())
    }

    fn set_checkpoint(&mut self, key: &[u8], value: &[u8]) -> Result<(), ErrorCode> {
        if let Some(outbox) = &mut self.outbox {
            let checkpoint = self.world.checkpoint(value)?;
            for server in checkpoint.servers {
                let notice = Notice::Checkpoint {
                    server,
                    position: self.position,
                    checkpoint: &checkpoint.description,
                };
                match tag_of(self.world, server) {
                    Some(tag) => outbox.announce(notice, &Audience::from([tag]), key, value)?,
                    None => self.world.report(
                        Event::new(Severity::Warning, c"CheckpointServerTagNotFound")
                            .detail(c"StorageServerID", server.abbreviated())
                            .detail(c"Checkpoint", &checkpoint.description),
                    ),
                }
            }
        }
        Ok(())
    }

    fn set_server_tag(&mut self, key: &[u8], value: &[u8]) -> Result<(), ErrorCode> {
        let server = Uid::leading(after(SERVER_TAGS.prefix(), key));
        let tag = decode_tag(value);
        if let Some(outbox) = &mut self.outbox {
            let audience = Audience::from([tag]);
            self.world.report(
                Event::info(c"ServerTag")
                    .detail(c"Server", server.abbreviated())
                    .detail(c"Tag", tag.to_string()),
            );
            let kind = c"SendingPrivatized_ServerTag";
            outbox.send_protocol(kind, &audience)?;
            outbox.announce(Notice::Privatized(kind), &audience, key, value)?;
        }
        self.keep(key, value);
        self.roster.take();
        match (self.occasion, self.viewer.placement()) {
            (Occasion::Commit { .. }, Some(placement)) => placement.retag(server, tag)?,
            (Occasion::Recovery, _) | (_, None) => {}
        }
        Ok(())
    }

    fn set_cached_range(&mut self, key: &[u8], value: &[u8]) {
        let begin = Bytes::copy_from_slice(after(CACHED_RANGES.prefix(), key));
        if self.outbox.is_some() {
            self.cached
                .insert(begin.clone(), Bytes::copy_from_slice(value));
        }
        match &mut self.viewer {
            Viewer::Proxy { catalog, .. } if begin != DATABASE_END => {
                catalog.cached.start(begin, Caching::decode(value));
            }
            Viewer::Proxy { .. } | Viewer::Resolver(_) | Viewer::Master => {}
        }
        self.keep(key, value);
    }

    fn set_server_listing(&mut self, key: &[u8], value: &[u8]) -> Result<(), ErrorCode> {
        self.keep(key, value);
        match (self.occasion, self.viewer.placement()) {
            (Occasion::Commit { .. }, Some(placement)) => {
                let server = Uid::leading(after(SERVER_LISTINGS.prefix(), key));
                placement.relist(server, value)?;
            }
            (Occasion::Recovery, _) | (_, None) => {}
        }
        Ok(())
    }

    fn set_change_feed(&mut self, key: &[u8], value: &[u8]) -> Result<(), ErrorCode> {
        if let (Some(outbox), Some(placement)) = (&mut self.outbox, self.viewer.placement()) {
            let range = Fields::versioned(value).range()?;
            let audience = placement.tags_within((&range).into());
            let notice = Notice::Privatized(c"SendingPrivatized_ChangeFeed");
            outbox.announce(notice, &audience, key, value)?;
        }
        Ok(())
    }

    fn set_twin(&mut self, key: &[u8], value: &[u8]) -> Result<(), ErrorCode> {
        let original = Uid::from_tuple(after(TWINS.prefix(), key));
        self.keep(key, value);
        self.paired.push(Pairing {
            original,
            twin: Uid::from_tuple(value),
        });
        if let Some(tag) = tag_of(self.world, original) {
            let notice = Notice::Privatized(c"SendingPrivatized_TSSID");
            self.announce(notice, tag, key, value)?;
        }
        Ok(())
    }

    fn set_quarantine(&mut self, key: &[u8], value: &[u8]) -> Result<(), ErrorCode> {
        self.keep(key, value);
        let twin = Uid::leading(after(QUARANTINE.prefix(), key));
        if let Some(tag) = self.announced_original(twin)? {
            let notice = Notice::Privatized(c"SendingPrivatized_TSSQuarantine");
            self.announce(notice, tag, key, value)?;
        }
        Ok(())
    }

    fn set_restore_end(&mut self, key: &[u8], value: &[u8]) {
        self.keep(key, value);
        if let Some(restores) = self.viewer.restores() {
            let name = after(RESTORE_ENDS.prefix(), key);
            let setting = |prefix: &[u8]| self.world.get(&[prefix, name].concat());
            restores.advance(Restore {
                name,
                begin: setting(RESTORE_BEGINS).map_or(Version(0), |begin| number(&begin)),
                end: number(value),
                added_prefix: &setting(RESTORE_ADDED_PREFIXES).unwrap_or_default(),
                removed_prefix: &setting(RESTORE_REMOVED_PREFIXES).unwrap_or_default(),
            });
        }
    }

    fn set_restore_version(&mut self, key: &[u8], value: &[u8]) {
        self.keep(key, value);
        let named = after(RESTORE_VERSIONS.prefix(), key).split_at_checked(Uid::LEN);
        if let (Some(restores), Some((name, begin))) = (self.viewer.restores(), named) {
            restores.set_version(name, begin, number(value));
        }
    }

    fn set_backup_range(&mut self, key: &[u8], value: &[u8]) -> Result<(), ErrorCode> {
        self.keep(key, value);
        if let Viewer::Proxy { catalog, .. } = &mut self.viewer {
            let backup = backup_range(self.world, key, value)?;
            catalog.backups.add(&backup);
            self.world.report(
                anonymous(c"LogRangeAdd")
                    .detail(c"LogRanges", catalog.backups.regions())
                    .detail(c"MutationKey", Bytes::copy_from_slice(key))
                    .detail(c"LogRangeBegin", backup.range.begin())
                    .detail(c"LogRangeEnd", backup.range.end()),
            );
        }
        Ok(())
    }

    fn set_global(&mut self, key: &[u8], value: &[u8]) -> Result<(), ErrorCode> {
        if self.outbox.is_some() {
            let spared = value
                .first()
                .filter(|_| key == KILL_STORAGE)
                .map(|locality| Locality(i8::from_le_bytes([*locality])));
            let mut audience = self.every_server();
            audience.retain(|tag| Some(tag.locality) != spared);
            audience.insert(Tag::CACHE);
            if let Some(outbox) = &mut self.outbox {
                let kind = c"SendingPrivatized_GlobalKeys";
                if key == LAST_EPOCH_END {
                    outbox.send_protocol(kind, &audience)?;
                }
                outbox.announce(Notice::Privatized(kind), &audience, key, value)?;
            }
        }
        Ok(())
    }

    fn set_tenant(&mut self, key: &[u8], value: &[u8]) -> Result<(), ErrorCode> {
        let entry = match self.occasion {
            Occasion::Recovery => self.world.stored_tenant(value)?,
            Occasion::Commit { .. } => self.world.tenant(value)?,
        };
        if let Viewer::Proxy {
            catalog,
            attendant,
            version,
        } = &mut self.viewer
        {
            self.world.report(
                Event::info(c"CommitProxyInsertTenant")
                    .detail(c"Tenant", &entry.name)
                    .detail(c"Id", entry.id)
                    .detail(c"Version", version.0),
            );
            catalog.tenants.add(&entry);
            attendant.tenant_added(entry.id, &entry.name);
        }
        self.keep(key, &entry.stored);
        if self.outbox.is_some() {
            let audience = self.every_server();
            if let Some(outbox) = &mut self.outbox {
                outbox.announce(Notice::Silent, &audience, key, value)?;
            }
        }
        Ok(())
    }

    fn clear_shards(&mut self, interval: Interval) -> Result<(), ErrorCode> {
        if let Some(clip) = SHARDS.clip(interval) {
            if let Some(placement) = self.viewer.placement() {
                let begin = after(SHARDS.prefix(), clip.begin());
                let end = after(SHARDS.prefix(), clip.end());
                let shards = Interval::new(begin, end)?;
                placement.merge(&range_of(shards));
            }
            self.discard(clip);
        }
        Ok(())
    }

    fn clear_configuration(&mut self, interval: Interval) -> Result<(), ErrorCode> {
        if let Some(clip) = CONFIGURATION.clip(interval) {
            self.discard(clip);
            if !MEMBERSHIP.iter().any(|keys| keys.encloses(interval)) {
                self.restart()?;
            }
        }
        Ok(())
    }

    fn clear_server_listings(&mut self, interval: Interval) -> Result<(), ErrorCode> {
        let listed = SERVER_LISTINGS.clip(interval);
        if let (Occasion::Commit { .. }, Some(clip)) = (self.occasion, listed) {
            let listing = single_key(clip).and_then(|key| self.world.get(key));
            match self.original_of(listing)? {
                Some(_) => self.unlisted.push(range_of(clip)),
                None => self.world.clear(clip),
            }
        }
        Ok(())
    }

    fn clear_server_tags(&mut self, interval: Interval) -> Result<(), ErrorCode> {
        if let Some(clip) = SERVER_TAGS.clip(interval) {
            if let Occasion::Commit {
                retiring_at: Some(version),
            } = self.occasion
            {
                self.retire_servers(clip, version)?;
            }
            self.discard(clip);
            self.roster.take();
            match (self.occasion, self.viewer.placement(), single_key(clip)) {
                (Occasion::Commit { .. }, Some(placement), Some(key)) => {
                    placement.forget(Uid::leading(after(SERVER_TAGS.prefix(), key)));
                }
                (Occasion::Recovery, _, _) | (_, None, _) | (_, _, None) => {}
            }
        }
        Ok(())
    }

    fn retire_servers(&mut self, clip: Interval, version: Version) -> Result<(), ErrorCode> {
        let retired = self.world.scan(clip);
        for row in &retired {
            let server = TaggedServer::decode(row);
            self.world.report(
                anonymous(c"ServerTagRemove")
                    .detail(c"PopVersion", version.0)
                    .detail(c"Tag", server.tag.to_string())
                    .detail(c"Server", server.id.abbreviated()),
            );
            self.viewer.retire(server.tag, version);
            let notice = Notice::Privatized(c"SendingPrivatized_ClearServerTag");
            self.retract(
                notice,
                server.tag,
                (&KeyRange::single(row.key.clone())).into(),
            )?;
        }
        let untagged = single_key(clip).filter(|_| retired.is_empty());
        let original = untagged
            .map(|key| Uid::leading(after(SERVER_TAGS.prefix(), key)))
            .map(|twin| self.announced_original(twin))
            .transpose()?
            .flatten();
        if let Some(tag) = original {
            let notice = Notice::Privatized(c"SendingPrivatized_TSSClearServerTag");
            self.retract(notice, tag, clip)?;
        }
        Ok(())
    }

    fn clear_tag_history(&mut self, interval: Interval) {
        if let Some(clip) = SERVER_TAG_HISTORY.clip(interval) {
            if let Occasion::Commit {
                retiring_at: Some(version),
            } = self.occasion
            {
                for row in self.world.scan(clip) {
                    let former = FormerTag::decode(&row);
                    self.world.report(
                        anonymous(c"ServerTagHistoryRemove")
                            .detail(c"PopVersion", version.0)
                            .detail(c"Tag", former.tag.to_string())
                            .detail(c"Version", former.until.0),
                    );
                    self.viewer.retire(former.tag, version);
                }
            }
            self.discard(clip);
        }
    }

    fn clear_restore_ends(&mut self, interval: Interval) {
        if let Some(clip) = RESTORE_ENDS.clip(interval) {
            self.discard(clip);
            if let Some(restores) = self.viewer.restores() {
                let first = after(RESTORE_ENDS.prefix(), interval.begin());
                let end = after(RESTORE_ENDS.prefix(), interval.end());
                restores.forget(
                    first,
                    Some(end).filter(|_| interval.end() != RESTORE_ENDS.end()),
                );
            }
        }
    }

    fn clear_restore_versions(&mut self, interval: Interval) -> Result<(), ErrorCode> {
        if let Some(clip) = RESTORE_VERSIONS.clip(interval) {
            self.discard(clip);
            let named = |key| after(RESTORE_VERSIONS.prefix(), key).split_at_checked(Uid::LEN);
            match (named(interval.begin()), named(interval.end())) {
                (Some((name, begin)), Some((last, end))) if name == last => {
                    if let Some(restores) = self.viewer.restores() {
                        let keys = Interval::new(begin, end)?;
                        restores.clear_versions(name, keys);
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn clear_backup_ranges(&mut self, interval: Interval) -> Result<(), ErrorCode> {
        if let Some(clip) = BACKUP_RANGES.clip(interval) {
            let (cleared, common) = (range_of(interval), range_of(clip));
            self.world.report(
                anonymous(c"LogRangeClear")
                    .detail(c"RangeBegin", cleared.begin())
                    .detail(c"RangeEnd", cleared.end())
                    .detail(c"IntersectBegin", common.begin())
                    .detail(c"IntersectEnd", common.end()),
            );
            if let Viewer::Proxy { catalog, .. } = &mut self.viewer {
                let removed = self.world.scan(clip);
                self.world.report(
                    anonymous(c"LogRangeClearBegin").detail(c"AffectedLogRanges", removed.len()),
                );
                for row in &removed {
                    let backup = backup_range(self.world, &row.key, &row.value)?;
                    self.world.report(
                        anonymous(c"LogRangeErase")
                            .detail(c"AffectedKey", &row.key)
                            .detail(c"AffectedValue", &row.value)
                            .detail(c"LogKeyBegin", backup.range.begin())
                            .detail(c"LogKeyEnd", backup.range.end())
                            .detail(c"LogDestination", &backup.destination),
                    );
                    catalog.backups.remove(&backup);
                }
                catalog.backups.coalesce();
                if self.world.validates() {
                    catalog.backups.assert_coalesced();
                }
            }
            self.discard(clip);
        }
        Ok(())
    }

    fn clear_twins(&mut self, interval: Interval) -> Result<(), ErrorCode> {
        if let Some(clip) = TWINS.clip(interval) {
            single_key(clip).ok_or_else(|| Fault::violated("one key is cleared at a time").code)?;
            let original = Uid::from_tuple(after(TWINS.prefix(), interval.begin()));
            self.discard(clip);
            if let Viewer::Proxy { catalog, .. } = &mut self.viewer {
                catalog.twins.remove(&original);
            }
            if let Some(tag) = tag_of(self.world, original) {
                let notice = Notice::Privatized(c"SendingPrivatized_ClearTSSMapping");
                self.retract(notice, tag, interval)?;
            }
        }
        Ok(())
    }

    fn clear_quarantine(&mut self, interval: Interval) -> Result<(), ErrorCode> {
        if let Some(clip) = QUARANTINE.clip(interval) {
            single_key(clip).ok_or_else(|| Fault::violated("one key is cleared at a time").code)?;
            self.discard(clip);
            let twin = Uid::leading(after(QUARANTINE.prefix(), interval.begin()));
            if let Some(tag) = self.announced_original(twin)? {
                let notice = Notice::Privatized(c"SendingPrivatized_ClearTSSQuarantine");
                self.retract(notice, tag, interval)?;
            }
        }
        Ok(())
    }

    fn clear_version_epoch(&mut self, interval: Interval) -> Result<(), ErrorCode> {
        if covers(interval, VERSION_EPOCH) {
            self.discard_key(VERSION_EPOCH);
            self.restart()?;
        }
        Ok(())
    }

    fn clear_tenants(&mut self, interval: Interval) -> Result<(), ErrorCode> {
        if let Some(clip) = TENANTS.clip(interval) {
            if let Viewer::Proxy {
                catalog,
                attendant,
                version,
            } = &mut self.viewer
            {
                let ids = TenantIds {
                    first: first_id(after(TENANTS.prefix(), clip.begin())),
                    end: interval
                        .end()
                        .strip_prefix(TENANTS.prefix())
                        .and_then(first_id),
                };
                self.world.report(
                    Event::info(c"CommitProxyEraseTenants")
                        .detail(c"BeginTenant", ids.first)
                        .detail(c"EndTenant", ids.end)
                        .detail(c"Version", version.0),
                );
                catalog.tenants.remove(ids);
                attendant.tenants_removed(ids);
            }
            self.discard(interval);
            self.retract_tenants(clip)?;
        }
        Ok(())
    }

    fn retract_tenants(&mut self, clip: Interval) -> Result<(), ErrorCode> {
        if self.outbox.is_some() {
            let audience = self.every_server();
            let last = [TENANTS.prefix(), DATABASE_END].concat();
            let end = match clip.end() < TENANTS.end() {
                true => clip.end(),
                false => &last,
            };
            let removed = Interval::new(clip.begin(), end)?;
            if let Some(outbox) = &mut self.outbox {
                outbox.retract(Notice::Silent, &audience, removed)?;
            }
        }
        Ok(())
    }

    fn clear_registration(&mut self, interval: Interval) {
        if covers(interval, METACLUSTER_REGISTRATION) {
            self.world
                .report(Event::info(c"ClearMetaclusterRegistration"));
            let registered = self.world.get(METACLUSTER_REGISTRATION);
            self.discard_key(METACLUSTER_REGISTRATION);
            if registered.is_some() {
                self.outcome = Outcome::Reconfigured;
            }
        }
    }

    fn finish_listings(&mut self) {
        self.unlisted
            .drain(..)
            .for_each(|range| self.world.clear((&range).into()));
    }

    fn finish_twins(&mut self) -> Result<(), ErrorCode> {
        if let Viewer::Proxy { catalog, .. } = &mut self.viewer {
            for Pairing { original, twin } in self.paired.drain(..) {
                let listing = self
                    .world
                    .get(&listing_key(twin))
                    .ok_or_else(|| Fault::violated("a paired server is listed").code)?;
                let contact = self.world.contact(&listing)?;
                let twin = catalog.twins.entry(original);
                *twin.or_insert_with(|| self.world.blank_contact()) = contact;
            }
        }
        Ok(())
    }

    fn finish_cached_ranges(&mut self) -> Result<(), ErrorCode> {
        let cached: Vec<_> = std::mem::take(&mut self.cached).into_iter().collect();
        if let (Some(outbox), Some(placement)) = (&mut self.outbox, self.viewer.placement()) {
            for range in cached.chunks_exact(2) {
                let (begin, end) = match Caching::decode(&range[0].1) {
                    Caching::Cached => (&range[0], &range[1]),
                    Caching::Uncached => (&range[1], &range[0]),
                };
                let audience = placement.tags_within(Interval::new(&begin.0, &end.0)?);
                let private_key = |key: &[u8]| private(&[CACHED_RANGES.prefix(), key].concat());
                let (first, last) = (private_key(&begin.0), private_key(&end.0));
                outbox.send_cached_range(
                    &audience,
                    Assignment {
                        key: &first,
                        value: &begin.1,
                    },
                    Assignment {
                        key: &last,
                        value: &end.1,
                    },
                )?;
            }
        }
        Ok(())
    }
}
