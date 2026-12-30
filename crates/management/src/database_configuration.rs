use std::{cmp::Ordering, collections::BTreeSet};

use bytes::Bytes;
use crustacean_encryption::json::Json;
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    host::Host,
};

use crate::number::lenient;

const UNSET: i32 = -1;
const NO_ENGINE: i32 = 8;
const MEMORY: i32 = 1;
const RADIX_TREE: i32 = 4;
const BALANCED_TREE: i32 = 2;
const SPILL_BY_REFERENCE: i32 = 2;
const FIRST_LOG_WITH_REFERENCES: i32 = 3;
const OLDEST_LOG: i32 = 6;
const NEWEST_LOG: i32 = 7;
const MODES: std::ops::Range<i32> = 0..3;
const ACROSS_DATACENTERS: &str = "dcid^2 x zoneid^2 x 1";
const ACROSS_THREE_DATACENTERS: &str = "dcid^3 x zoneid^2 x 1";
const ACROSS_HALLS: &str = "data_hall^2 x zoneid^2 x 1";
const ACROSS_THREE_HALLS: &str = "data_hall^3 x 1";
const ACROSS_TWO_HALLS: &str = "data_hall^2 x 1";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Numbers {
    pub initialized: i32,
    pub commit_proxies: i32,
    pub read_version_proxies: i32,
    pub resolvers: i32,
    pub logs: i32,
    pub usual_commit_proxies: i32,
    pub usual_read_version_proxies: i32,
    pub usual_resolvers: i32,
    pub usual_logs: i32,
    pub log_replicas: i32,
    pub log_anti_quorum: i32,
    pub log_version: i32,
    pub log_engine: i32,
    pub log_spill: i32,
    pub storage_replicas: i32,
    pub storage_engine: i32,
    pub test_storages: i32,
    pub test_engine: i32,
    pub log_routers: i32,
    pub remote_logs: i32,
    pub remote_log_replicas: i32,
    pub usable_regions: i32,
    pub repopulate_anti_quorum: i32,
    pub backup_workers: i32,
    pub wiggle_speed: i32,
    pub wiggle_engine: i32,
    pub migration: i32,
    pub blob_granules: i32,
    pub tenant_mode: i32,
    pub encryption_mode: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Usual {
    pub commit_proxies: i32,
    pub read_version_proxies: i32,
    pub resolvers: i32,
    pub logs: i32,
    pub most_read_version_proxies: i32,
    pub commit_proxies_for_each_other: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Assignment {
    Refused,
    Done,
    SplitProxies,
    StoragePolicy,
    LogPolicy,
    RemoteLogPolicy,
    Regions,
    WiggleLocality,
    TenantMode,
    EncryptionMode,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Proxies {
    pub commit: i32,
    pub read_version: i32,
    pub both: i32,
}

fn chosen(count: i32, usual: i32) -> i32 {
    match count {
        UNSET => usual,
        _ => count,
    }
}

impl Numbers {
    pub fn desired_logs(&self) -> i32 {
        chosen(self.logs, self.usual_logs)
    }

    pub fn desired_commit_proxies(&self) -> i32 {
        chosen(self.commit_proxies, self.usual_commit_proxies)
    }

    pub fn desired_read_version_proxies(&self) -> i32 {
        chosen(self.read_version_proxies, self.usual_read_version_proxies)
    }

    pub fn desired_resolvers(&self) -> i32 {
        chosen(self.resolvers, self.usual_resolvers)
    }

    pub fn assign(&mut self, name: &[u8], value: &[u8]) -> Assignment {
        let number = lenient(value);
        let place = match name {
            b"initialized" => {
                self.initialized = 1;
                None
            }
            b"commit_proxies" => Some(&mut self.commit_proxies),
            b"grv_proxies" => Some(&mut self.read_version_proxies),
            b"resolvers" => Some(&mut self.resolvers),
            b"logs" => Some(&mut self.logs),
            b"log_replicas" => Some(&mut self.log_replicas),
            b"log_anti_quorum" => Some(&mut self.log_anti_quorum),
            b"storage_replicas" => Some(&mut self.storage_replicas),
            b"tss_count" => Some(&mut self.test_storages),
            b"log_version" => Some(&mut self.log_version),
            b"log_engine" => Some(&mut self.log_engine),
            b"log_spill" => Some(&mut self.log_spill),
            b"storage_engine" => Some(&mut self.storage_engine),
            b"tss_storage_engine" => Some(&mut self.test_engine),
            b"auto_commit_proxies" => Some(&mut self.usual_commit_proxies),
            b"auto_grv_proxies" => Some(&mut self.usual_read_version_proxies),
            b"auto_resolvers" => Some(&mut self.usual_resolvers),
            b"auto_logs" => Some(&mut self.usual_logs),
            b"log_routers" => Some(&mut self.log_routers),
            b"remote_logs" => Some(&mut self.remote_logs),
            b"remote_log_replicas" => Some(&mut self.remote_log_replicas),
            b"backup_worker_enabled" => Some(&mut self.backup_workers),
            b"usable_regions" => Some(&mut self.usable_regions),
            b"repopulate_anti_quorum" => Some(&mut self.repopulate_anti_quorum),
            b"perpetual_storage_wiggle" => Some(&mut self.wiggle_speed),
            b"perpetual_storage_wiggle_engine" => Some(&mut self.wiggle_engine),
            b"storage_migration_type" => Some(&mut self.migration),
            b"blob_granules_enabled" => Some(&mut self.blob_granules),
            _ => None,
        };
        let is_number = place.is_some();
        if let Some(place) = place {
            *place = number;
        }
        self.settle(name);
        match name {
            b"commit_proxies" | b"grv_proxies" if number == UNSET => Assignment::SplitProxies,
            b"proxies" => Assignment::SplitProxies,
            b"storage_replication_policy" => Assignment::StoragePolicy,
            b"log_replication_policy" => Assignment::LogPolicy,
            b"remote_log_policy" => Assignment::RemoteLogPolicy,
            b"regions" => Assignment::Regions,
            b"perpetual_storage_wiggle_locality" => Assignment::WiggleLocality,
            b"tenant_mode" => Assignment::TenantMode,
            b"encryption_at_rest_mode" => Assignment::EncryptionMode,
            b"initialized" => Assignment::Done,
            _ if is_number || name.starts_with(b"excluded/") => Assignment::Done,
            _ => Assignment::Refused,
        }
    }

    fn settle(&mut self, name: &[u8]) {
        let largest = self.log_replicas / 2;
        match name {
            b"log_replicas" => self.log_anti_quorum = self.log_anti_quorum.min(largest),
            b"log_anti_quorum" if self.log_replicas > 0 => {
                self.log_anti_quorum = self.log_anti_quorum.min(largest);
            }
            b"log_version" => self.log_version = self.log_version.clamp(OLDEST_LOG, NEWEST_LOG),
            b"log_engine" if [MEMORY, RADIX_TREE].contains(&self.log_engine) => {
                self.log_engine = BALANCED_TREE;
            }
            b"backup_worker_enabled" => {
                self.backup_workers = i32::from(self.backup_workers != 0);
            }
            b"blob_granules_enabled" => {
                self.blob_granules = i32::from(self.blob_granules != 0);
            }
            _ => {}
        }
    }

    pub fn split_proxies(&mut self, host: &impl Host, stored: Proxies, usual: &Usual) {
        let told = |kind| Event::new(Severity::Debug, kind).by(Reporter::Nobody);
        let number = |number: i32| i64::from(number);
        if stored.both > 1 {
            host.mention(told(c"OverwriteProxiesCount"), |event| {
                event
                    .detail(c"CPCount", number(self.commit_proxies))
                    .detail(c"MutableCPCount", number(stored.commit))
                    .detail(c"GrvCount", number(self.read_version_proxies))
                    .detail(c"MutableGrvCPCount", number(stored.read_version))
                    .detail(c"MutableProxiesCount", number(stored.both))
            });
            self.divide(stored, usual);
            host.mention(told(c"OverwriteProxiesCountResult"), |event| {
                event
                    .detail(c"CommitProxyCount", number(self.commit_proxies))
                    .detail(c"GrvProxyCount", number(self.read_version_proxies))
                    .detail(c"ProxyCount", number(stored.both))
            });
        }
    }

    fn divide(&mut self, stored: Proxies, usual: &Usual) {
        let Proxies {
            commit,
            read_version,
            both,
        } = stored;
        let is_commit_known = commit > 0 && read_version == UNSET;
        let is_read_version_known = read_version > 0 && commit == UNSET;
        match (is_commit_known, is_read_version_known) {
            (true, _) => match both > commit {
                true => self.read_version_proxies = both - commit,
                false => {
                    self.read_version_proxies = 1;
                    self.commit_proxies = both - 1;
                }
            },
            (_, true) => match both > read_version {
                true => self.commit_proxies = both - self.read_version_proxies,
                false => {
                    self.commit_proxies = 1;
                    self.read_version_proxies = both - 1;
                }
            },
            _ if commit == UNSET && read_version == UNSET => {
                let share = both / (usual.commit_proxies_for_each_other + 1);
                self.read_version_proxies = share.min(usual.most_read_version_proxies).max(1);
                self.commit_proxies = both - self.read_version_proxies;
            }
            _ => {}
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Satellite {
    pub datacenter: Bytes,
    pub priority: i32,
    pub logs: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Spread {
    pub replicas: i32,
    pub usable_datacenters: i32,
    pub anti_quorum: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Region {
    pub datacenter: Bytes,
    pub priority: i32,
    pub satellite_logs: i32,
    pub spread: Spread,
    pub fallback: Spread,
    pub policy: Option<String>,
    pub fallback_policy: Option<String>,
    pub satellites: Vec<Satellite>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Policies {
    pub storage: Option<String>,
    pub log: Option<String>,
    pub remote_log: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Locality {
    Readable,
    Unreadable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fitness {
    Valid,
    Invalid,
}

impl From<bool> for Fitness {
    fn from(is_valid: bool) -> Self {
        match is_valid {
            true => Self::Valid,
            false => Self::Invalid,
        }
    }
}

fn text(written: impl Into<Vec<u8>>) -> Json {
    Json::Text(written.into())
}

fn whole(number: i32) -> Json {
    Json::Integer(number.into())
}

impl Region {
    fn is_fit(&self) -> bool {
        let is_covered = self.policy.is_some() && !self.satellites.is_empty();
        let has_fallback = self.fallback.usable_datacenters != 0;
        let mut known = BTreeSet::from([Bytes::new(), self.datacenter.clone()]);
        let mut satellites = self.satellites.iter();
        self.spread.replicas >= 0
            && self.spread.anti_quorum >= 0
            && self.spread.usable_datacenters >= 1
            && (self.spread.replicas == 0 || is_covered)
            && (!has_fallback || (self.spread.replicas > 0 && self.fallback.replicas > 0))
            && satellites.all(|satellite| known.insert(satellite.datacenter.clone()))
    }

    fn redundancy(&self) -> Option<&'static str> {
        let spread = |spread: Spread| {
            let Spread {
                replicas,
                usable_datacenters,
                anti_quorum,
            } = spread;
            [replicas, usable_datacenters, anti_quorum]
        };
        let is_alone = self.fallback.usable_datacenters == 0;
        let falls_back = spread(self.fallback) == [2, 1, 0];
        match (spread(self.spread), is_alone, falls_back) {
            ([1, 1, 0], true, _) => Some("one_satellite_single"),
            ([2, 1, 0], true, _) => Some("one_satellite_double"),
            ([3, 1, 0], true, _) => Some("one_satellite_triple"),
            ([4, 2, 0], _, true) => Some("two_satellite_safe"),
            ([4, 2, 2], _, true) => Some("two_satellite_fast"),
            _ => None,
        }
    }

    fn document(&self) -> Json {
        let datacenter = |id: &Bytes, priority| {
            Json::object([("id", text(id.to_vec())), ("priority", whole(priority))])
        };
        let logs = |count: i32| (count != UNSET).then(|| whole(count));
        let satellites = self.satellites.iter().map(|satellite| {
            datacenter(&satellite.datacenter, satellite.priority)
                .with("satellite", Some(whole(1)))
                .with("satellite_logs", logs(satellite.logs))
        });
        let own = datacenter(&self.datacenter, self.priority);
        let datacenters = std::iter::once(own).chain(satellites).collect();
        let region = Json::object([("datacenters", Json::Array(datacenters))])
            .with("satellite_logs", logs(self.satellite_logs));
        match (self.redundancy(), self.spread.replicas) {
            (Some(mode), _) => region.with("satellite_redundancy_mode", Some(text(mode))),
            (None, 0) => region,
            (None, _) => region
                .with("satellite_log_replicas", Some(whole(self.spread.replicas)))
                .with(
                    "satellite_usable_dcs",
                    Some(whole(self.spread.usable_datacenters)),
                )
                .with(
                    "satellite_anti_quorum",
                    Some(whole(self.spread.anti_quorum)),
                )
                .with("satellite_log_policy", self.policy.clone().map(text))
                .with(
                    "satellite_log_replicas_fallback",
                    Some(whole(self.fallback.replicas)),
                )
                .with(
                    "satellite_usable_dcs_fallback",
                    Some(whole(self.fallback.usable_datacenters)),
                )
                .with(
                    "satellite_anti_quorum_fallback",
                    Some(whole(self.fallback.anti_quorum)),
                )
                .with(
                    "satellite_log_policy_fallback",
                    self.fallback_policy.clone().map(text),
                ),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Configuration {
    pub numbers: Numbers,
    pub policies: Policies,
    pub regions: Vec<Region>,
}

impl Configuration {
    pub fn fitness(&self, locality: Locality) -> Fitness {
        let is_fit = locality == Locality::Readable
            && self.has_fit_logs()
            && self.has_fit_roles()
            && self.has_fit_storage()
            && self.has_fit_regions();
        is_fit.into()
    }

    fn has_fit_logs(&self) -> bool {
        let numbers = &self.numbers;
        let remote_logs = chosen(numbers.remote_logs, numbers.desired_logs());
        let spills_by_reference = numbers.log_spill == SPILL_BY_REFERENCE;
        (0..=numbers.log_replicas / 2).contains(&numbers.log_anti_quorum)
            && numbers.log_replicas >= 1
            && (OLDEST_LOG..=NEWEST_LOG).contains(&numbers.log_version)
            && numbers.log_engine != NO_ENGINE
            && numbers.log_spill != 0
            && (!spills_by_reference || numbers.log_version >= FIRST_LOG_WITH_REFERENCES)
            && self.policies.log.is_some()
            && remote_logs >= 1
            && numbers.remote_log_replicas >= 0
    }

    fn has_fit_roles(&self) -> bool {
        let numbers = &self.numbers;
        let counts = [
            numbers.desired_commit_proxies(),
            numbers.desired_read_version_proxies(),
            numbers.desired_logs(),
            numbers.desired_resolvers(),
            numbers.usual_commit_proxies,
            numbers.usual_read_version_proxies,
            numbers.usual_resolvers,
            numbers.usual_logs,
        ];
        numbers.initialized != 0 && counts.iter().all(|count| *count >= 1)
    }

    fn has_fit_storage(&self) -> bool {
        let numbers = &self.numbers;
        numbers.storage_replicas >= 1
            && numbers.storage_engine != NO_ENGINE
            && self.policies.storage.is_some()
            && (0..=1).contains(&numbers.wiggle_speed)
            && numbers.migration != 0
            && MODES.contains(&numbers.tenant_mode)
            && MODES.contains(&numbers.encryption_mode)
    }

    fn has_fit_regions(&self) -> bool {
        let numbers = &self.numbers;
        let is_spread_already = self.policies.log.as_deref() == Some(ACROSS_DATACENTERS);
        let count = (numbers.usable_regions, self.regions.len());
        let has_right_count = matches!(count, (1, 0..=2) | (2, 2));
        let mut known = BTreeSet::from([Bytes::new()]);
        let mut regions = self.regions.iter();
        has_right_count
            && (0..=1).contains(&numbers.repopulate_anti_quorum)
            && self
                .regions
                .first()
                .is_none_or(|region| region.priority >= 0)
            && (self.regions.is_empty() || !is_spread_already)
            && regions.all(|region| known.insert(region.datacenter.clone()) && region.is_fit())
    }

    fn redundancy(&self) -> Option<&'static str> {
        let numbers = &self.numbers;
        let policies = &self.policies;
        let log = policies.log.as_deref().unwrap_or_default();
        let storage = policies.storage.as_deref().unwrap_or_default();
        let replicas = (numbers.log_replicas, numbers.storage_replicas);
        match (numbers.log_anti_quorum.cmp(&0), replicas, log, storage) {
            (Ordering::Less | Ordering::Greater, ..) => None,
            (_, (1, 1), ..) => Some("single"),
            (_, (2, 2), ..) => Some("double"),
            (_, (4, 6), ACROSS_DATACENTERS, ACROSS_THREE_DATACENTERS) => Some("three_datacenter"),
            (_, (4, 4), ACROSS_DATACENTERS, ACROSS_DATACENTERS) => {
                Some("three_datacenter_fallback")
            }
            (_, (3, 3), ..) => Some("triple"),
            (_, (4, 3), ACROSS_HALLS, ACROSS_THREE_HALLS) => Some("three_data_hall"),
            (_, (4, 2), ACROSS_HALLS, ACROSS_TWO_HALLS) => Some("three_data_hall_fallback"),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum PolicyDetail {
    Shown,
    Hidden,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Names<'a> {
    pub log_engine: &'a [u8],
    pub storage_engine: &'a [u8],
    pub test_engine: &'a [u8],
    pub wiggle_engine: &'a [u8],
    pub wiggle_locality: &'a [u8],
    pub migration: &'a [u8],
    pub tenant_mode: &'a [u8],
    pub encryption_mode: &'a [u8],
}

impl Configuration {
    pub fn document(
        &self,
        names: &Names<'_>,
        usual: &Usual,
        detail: PolicyDetail,
        is_overridden: impl Fn(&str) -> bool,
    ) -> Json {
        match self.numbers.initialized {
            0 => Json::object([]),
            _ => self.described(names, usual, detail, is_overridden),
        }
    }

    fn described(
        &self,
        names: &Names<'_>,
        usual: &Usual,
        detail: PolicyDetail,
        is_overridden: impl Fn(&str) -> bool,
    ) -> Json {
        let numbers = &self.numbers;
        let unusual = |document: Json, name: &str, count: i32, usual: i32| {
            let is_shown = count != usual || is_overridden(name);
            document.with(name, is_shown.then(|| whole(count)))
        };
        let (commit_proxies, read_version_proxies) = (
            numbers.desired_commit_proxies(),
            numbers.desired_read_version_proxies(),
        );
        let has_new_logs = numbers.log_version > OLDEST_LOG || is_overridden("log_version");
        let has_regions = !self.regions.is_empty();
        let has_tests = numbers.test_storages > 0;
        let document = self.with_redundancy(Json::object([]), detail);
        let document = self
            .with_remote_redundancy(document, detail)
            .with(
                "log_version",
                has_new_logs.then(|| whole(numbers.log_version)),
            )
            .with("log_engine", Some(text(names.log_engine)))
            .with("storage_engine", Some(text(names.storage_engine)))
            .with("tss_count", has_tests.then(|| whole(numbers.test_storages)))
            .with(
                "tss_storage_engine",
                has_tests.then(|| text(names.test_engine)),
            )
            .with("log_spill", Some(whole(numbers.log_spill)))
            .with("usable_regions", Some(whole(numbers.usable_regions)))
            .with("regions", has_regions.then(|| self.regions()))
            .with("logs", Some(whole(numbers.desired_logs())))
            .with("commit_proxies", Some(whole(commit_proxies)))
            .with("grv_proxies", Some(whole(read_version_proxies)))
            .with(
                "proxies",
                Some(whole(commit_proxies + read_version_proxies)),
            )
            .with("resolvers", Some(whole(numbers.desired_resolvers())));
        let document = [
            ("log_routers", numbers.log_routers, UNSET),
            ("remote_logs", numbers.remote_logs, UNSET),
            ("repopulate_anti_quorum", numbers.repopulate_anti_quorum, 0),
            (
                "auto_commit_proxies",
                numbers.usual_commit_proxies,
                usual.commit_proxies,
            ),
            (
                "auto_grv_proxies",
                numbers.usual_read_version_proxies,
                usual.read_version_proxies,
            ),
            ("auto_resolvers", numbers.usual_resolvers, usual.resolvers),
            ("auto_logs", numbers.usual_logs, usual.logs),
        ]
        .into_iter()
        .fold(document, |document, (name, count, usual)| {
            unusual(document, name, count, usual)
        });
        let has_wiggle_engine = numbers.wiggle_engine != NO_ENGINE;
        document
            .with("backup_worker_enabled", Some(whole(numbers.backup_workers)))
            .with(
                "perpetual_storage_wiggle",
                Some(whole(numbers.wiggle_speed)),
            )
            .with(
                "perpetual_storage_wiggle_locality",
                Some(text(names.wiggle_locality)),
            )
            .with(
                "perpetual_storage_wiggle_engine",
                has_wiggle_engine.then(|| text(names.wiggle_engine)),
            )
            .with("storage_migration_type", Some(text(names.migration)))
            .with("blob_granules_enabled", Some(whole(numbers.blob_granules)))
            .with("tenant_mode", Some(text(names.tenant_mode)))
            .with("encryption_at_rest_mode", Some(text(names.encryption_mode)))
    }

    pub fn regions(&self) -> Json {
        Json::Array(self.regions.iter().map(Region::document).collect())
    }

    fn with_redundancy(&self, document: Json, detail: PolicyDetail) -> Json {
        let numbers = &self.numbers;
        let policy = |policy: &Option<String>| match detail {
            PolicyDetail::Shown => policy.clone().map(text),
            PolicyDetail::Hidden => None,
        };
        match self.redundancy() {
            Some(mode) => document.with("redundancy_mode", Some(text(mode))),
            None => document
                .with("storage_replicas", Some(whole(numbers.storage_replicas)))
                .with("log_replicas", Some(whole(numbers.log_replicas)))
                .with("log_anti_quorum", Some(whole(numbers.log_anti_quorum)))
                .with("storage_replication_policy", policy(&self.policies.storage))
                .with("log_replication_policy", policy(&self.policies.log)),
        }
    }

    fn with_remote_redundancy(&self, document: Json, detail: PolicyDetail) -> Json {
        let replicas = self.numbers.remote_log_replicas;
        let named = |mode: &str| Some(text(mode));
        match (replicas, detail) {
            (1, _) => document.with("remote_redundancy_mode", named("remote_single")),
            (2, _) => document.with("remote_redundancy_mode", named("remote_double")),
            (3, _) => document.with("remote_redundancy_mode", named("remote_triple")),
            (4.., PolicyDetail::Shown) => {
                document.with("remote_log_replicas", Some(whole(replicas)))
            }
            (4.., PolicyDetail::Hidden) => document
                .with("remote_log_replicas", Some(whole(replicas)))
                .with(
                    "remote_log_policy",
                    self.policies.remote_log.clone().map(text),
                ),
            _ => document,
        }
    }
}
