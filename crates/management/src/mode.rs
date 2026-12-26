use std::collections::BTreeMap;

use bytes::{BufMut, Bytes, BytesMut};
use crustacean_core::{error::ErrorCode, system};
use crustacean_log_system::policy::Policy;
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
};

use crate::number::{leading, lenient, whole};

pub const PREFIX: &[u8] = b"\xff/conf/";
const POLICY_PROTOCOL: u64 = 0x0FDB_00B0_6201_0001;

pub type Settings = BTreeMap<Bytes, Bytes>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProxyLimits {
    pub usual_grv: i32,
    pub usual_commit: i32,
    pub most_grv: i32,
    pub commit_per_grv: i32,
}

pub trait Clerk {
    fn lock(&self) -> Bytes;
    fn proxy_limits(&self) -> ProxyLimits;
    fn exclusion(&self, address: &[u8]) -> Option<Bytes>;
    fn regions(&self, description: &[u8]) -> Result<Bytes, Fault>;
    fn filters_localities(&self, filter: &[u8]) -> bool;
    fn announce(&self, message: &[u8]);
    fn report(&self, event: Event);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
enum Engine {
    BTreeV1 = 0,
    Memory = 1,
    BTreeV2 = 2,
    Redwood = 3,
    RadixTree = 4,
    RocksDb = 5,
    ShardedRocksDb = 6,
    None = 7,
}

impl Engine {
    fn named(name: &[u8]) -> Option<Self> {
        match name {
            b"ssd-1" => Some(Self::BTreeV1),
            b"ssd-2" | b"ssd" => Some(Self::BTreeV2),
            b"redwood" | b"ssd-redwood-1" | b"ssd-redwood-1-experimental" => Some(Self::Redwood),
            b"ssd-rocksdb-v1" => Some(Self::RocksDb),
            b"ssd-sharded-rocksdb" => Some(Self::ShardedRocksDb),
            b"memory" => Some(Self::Memory),
            b"memory-radixtree-beta" => Some(Self::RadixTree),
            b"none" => Some(Self::None),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Engines {
    log: Engine,
    storage: Engine,
}

impl Engines {
    fn named(mode: &[u8]) -> Option<Self> {
        let (log, storage) = match mode {
            b"ssd-1" => (Engine::BTreeV1, Engine::BTreeV1),
            b"ssd" | b"ssd-2" => (Engine::BTreeV2, Engine::BTreeV2),
            b"ssd-redwood-1" | b"ssd-redwood-1-experimental" => (Engine::BTreeV2, Engine::Redwood),
            b"ssd-rocksdb-v1" => (Engine::BTreeV2, Engine::RocksDb),
            b"ssd-sharded-rocksdb" => (Engine::BTreeV2, Engine::ShardedRocksDb),
            b"memory" | b"memory-2" => (Engine::BTreeV2, Engine::Memory),
            b"memory-1" => (Engine::Memory, Engine::Memory),
            b"memory-radixtree-beta" => (Engine::BTreeV2, Engine::RadixTree),
            _ => (Engine::None, Engine::None),
        };
        (storage != Engine::None).then_some(Self { log, storage })
    }

    fn settings(self) -> Settings {
        [
            setting(b"log_engine", number(self.log as i32)),
            setting(b"storage_engine", number(self.storage as i32)),
        ]
        .into()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Redundancy {
    storage_replicas: i32,
    log_replicas: i32,
    storage: Policy,
    log: Policy,
}

fn zones(count: usize) -> Policy {
    Policy::across(count, b"zoneid", Policy::One)
}

fn uniform(replicas: i32, policy: Policy) -> Redundancy {
    Redundancy {
        storage_replicas: replicas,
        log_replicas: replicas,
        storage: policy.clone(),
        log: policy,
    }
}

impl Redundancy {
    fn named(mode: &[u8]) -> Option<Self> {
        match mode {
            b"single" => Some(uniform(1, Policy::One)),
            b"double" | b"fast_recovery_double" => Some(uniform(2, zones(2))),
            b"triple" | b"fast_recovery_triple" => Some(uniform(3, zones(3))),
            b"three_datacenter" | b"multi_dc" => Some(Self {
                storage_replicas: 6,
                log_replicas: 4,
                storage: Policy::across(3, b"dcid", zones(2)),
                log: Policy::across(2, b"dcid", zones(2)),
            }),
            b"three_datacenter_fallback" => Some(uniform(4, Policy::across(2, b"dcid", zones(2)))),
            b"three_data_hall" => Some(Self {
                storage_replicas: 3,
                log_replicas: 4,
                storage: Policy::across(3, b"data_hall", Policy::One),
                log: Policy::across(2, b"data_hall", zones(2)),
            }),
            b"three_data_hall_fallback" => Some(Self {
                storage_replicas: 2,
                log_replicas: 4,
                storage: Policy::across(2, b"data_hall", Policy::One),
                log: Policy::across(2, b"data_hall", zones(2)),
            }),
            _ => None,
        }
    }

    fn settings(self) -> Settings {
        [
            setting(b"storage_replicas", number(self.storage_replicas)),
            setting(b"log_replicas", number(self.log_replicas)),
            setting(b"log_anti_quorum", number(0)),
            setting(b"storage_replication_policy", encoded(Some(&self.storage))),
            setting(b"log_replication_policy", encoded(Some(&self.log))),
        ]
        .into()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RemoteRedundancy {
    log_replicas: i32,
    log: Option<Policy>,
}

impl RemoteRedundancy {
    fn named(mode: &[u8]) -> Option<Self> {
        let (log_replicas, log) = match mode {
            b"remote_default" => Some((0, None)),
            b"remote_single" => Some((1, Some(Policy::One))),
            b"remote_double" => Some((2, Some(zones(2)))),
            b"remote_triple" => Some((3, Some(zones(3)))),
            b"remote_three_data_hall" => Some((4, Some(Policy::across(2, b"data_hall", zones(2))))),
            _ => None,
        }?;
        Some(Self { log_replicas, log })
    }

    fn settings(self) -> Settings {
        [
            setting(b"remote_log_replicas", number(self.log_replicas)),
            setting(b"remote_log_policy", encoded(self.log.as_ref())),
        ]
        .into()
    }
}

pub fn name(setting: &[u8]) -> Bytes {
    [PREFIX, setting].concat().into()
}

fn number(value: i32) -> Bytes {
    value.to_string().into()
}

fn setting(name_of: &[u8], value: Bytes) -> (Bytes, Bytes) {
    (name(name_of), value)
}

fn encoded(policy: Option<&Policy>) -> Bytes {
    let mut encoded = BytesMut::new();
    encoded.put_u64_le(POLICY_PROTOCOL);
    match policy {
        Some(policy) => policy.encode(&mut encoded),
        None => {
            encoded.put_u32_le(4);
            encoded.put_slice(b"None");
        }
    }
    encoded.freeze()
}

fn only(name_of: &[u8], value: impl Into<Bytes>) -> Settings {
    [setting(name_of, value.into())].into()
}

fn find(text: &[u8], pattern: &[u8]) -> Option<usize> {
    text.windows(pattern.len())
        .position(|window| window == pattern)
}

fn head(text: &[u8], end: u8) -> &[u8] {
    text.split(|byte| *byte == end).next().unwrap_or_default()
}

fn choice(key: &[u8], names: &[&str], value: &[u8], clerk: &impl Clerk) -> Settings {
    let chosen = names
        .iter()
        .position(|name| !name.is_empty() && name.as_bytes() == value);
    match chosen {
        Some(number) => only(key, number.to_string()),
        None => {
            let names = names.iter().filter(|name| !name.is_empty());
            let names = names.copied().collect::<Vec<_>>().join("|");
            let key = String::from_utf8_lossy(key);
            clerk.announce(format!("Error: Only {names} are valid for {key}.\n").as_bytes());
            Settings::new()
        }
    }
}

fn split_proxies(value: &[u8], clerk: &impl Clerk) -> Settings {
    let ProxyLimits {
        usual_grv,
        usual_commit,
        most_grv,
        commit_per_grv,
    } = clerk.proxy_limits();
    clerk.announce(
        b"Warning: Proxy role is being split into GRV Proxy and Commit Proxy, now prefer configuring \
          'grv_proxies' and 'commit_proxies' separately. Generally we should follow that 'commit_proxies' \
          is three times of 'grv_proxies' count and 'grv_proxies' should be not more than 4.\n",
    );
    let specified = lenient(value);
    let count = match specified {
        -1 => usual_grv + usual_commit,
        count => count,
    };
    match count {
        ..2 => {
            clerk.announce(
                b"Error: At least 2 proxies (1 GRV proxy and 1 Commit proxy) are required.\n",
            );
            Settings::new()
        }
        _ => {
            let grv = most_grv.min(count / (commit_per_grv + 1)).max(1);
            let commit = count - grv;
            clerk.announce(
                format!(
                    "{count} proxies are automatically converted into {grv} GRV proxies and {commit} Commit proxies.\n"
                )
                .as_bytes(),
            );
            clerk.report(
                Event::info(c"DatabaseConfigurationProxiesSpecified")
                    .by(Reporter::Nobody)
                    .detail(c"SpecifiedProxies", i64::from(specified))
                    .detail(c"EffectiveSpecifiedProxies", i64::from(count))
                    .detail(c"ConvertedGrvProxies", i64::from(grv))
                    .detail(c"ConvertedCommitProxies", i64::from(commit)),
            );
            [
                setting(b"grv_proxies", number(grv)),
                setting(b"commit_proxies", number(commit)),
            ]
            .into()
        }
    }
}

fn counted(key: &[u8], value: &Bytes) -> Settings {
    whole(value)
        .map(|_| only(key, value.clone()))
        .unwrap_or_default()
}

fn wiggle(key: &[u8], value: &Bytes, clerk: &impl Clerk) -> Settings {
    match whole(value) {
        None => Settings::new(),
        Some(0 | 1) => only(key, value.clone()),
        Some(_) => {
            clerk.announce(
                b"Error: Only 0 and 1 are valid values of perpetual_storage_wiggle at present.\n",
            );
            Settings::new()
        }
    }
}

fn wiggled_locality(key: &[u8], value: &Bytes, clerk: &impl Clerk) -> Settings {
    match clerk.filters_localities(value) {
        true => only(key, value.clone()),
        false => {
            clerk.announce(
                b"Error: perpetual_storage_wiggle_locality should be in <locality_key>:<locality_value> \
                  format or enter 0 to disable the locality match for wiggling.\n",
            );
            Settings::new()
        }
    }
}

fn granules(key: &[u8], value: &Bytes, clerk: &impl Clerk) -> Result<Settings, Fault> {
    leading(value)
        .ok_or(Fault::genuine(ErrorCode::UNKNOWN_ERROR))
        .map(|enabled| match enabled {
            0 | 1 => only(key, value.clone()),
            _ => {
                clerk.announce(
                    b"Error: Only 0 or 1 are valid values for blob_granules_enabled. \
                      1 enables blob granules and 0 disables them.\n",
                );
                Settings::new()
            }
        })
}

fn excluded(value: &[u8], clerk: &impl Clerk) -> Settings {
    let addresses = value.strip_suffix(b",").unwrap_or(value);
    let addresses = addresses.split(|byte| *byte == b',');
    addresses
        .filter(|_| !value.is_empty())
        .filter_map(|address| {
            let key = clerk.exclusion(address);
            if key.is_none() {
                clerk.announce(&[b"Error: invalid address format: ", address, b"\n"].concat());
            }
            key.map(|key| (key, Bytes::new()))
        })
        .collect()
}

fn engine(key: &[u8], value: &[u8], clerk: &impl Clerk) -> Settings {
    match Engine::named(head(value, b':')) {
        Some(engine) => only(key, number(engine as i32)),
        None => {
            clerk.announce(
                &[
                    b"Error: Invalid value for ",
                    key,
                    b" (",
                    value,
                    b"): Storage engine type is not recognized.\n",
                ]
                .concat(),
            );
            Settings::new()
        }
    }
}

fn chosen(key: &[u8], value: &Bytes, clerk: &impl Clerk) -> Result<Settings, Fault> {
    let settings = match key {
        b"proxies" => whole(value)
            .map(|_| split_proxies(value, clerk))
            .unwrap_or_default(),
        b"logs"
        | b"commit_proxies"
        | b"grv_proxies"
        | b"resolvers"
        | b"remote_logs"
        | b"log_routers"
        | b"usable_regions"
        | b"repopulate_anti_quorum"
        | b"count" => counted(key, value),
        b"regions" => only(key, clerk.regions(value)?),
        b"perpetual_storage_wiggle" => wiggle(key, value, clerk),
        b"perpetual_storage_wiggle_locality" => wiggled_locality(key, value, clerk),
        b"storage_migration_type" => choice(
            key,
            &["", "disabled", "aggressive", "gradual"],
            value,
            clerk,
        ),
        b"blob_granules_enabled" => granules(key, value, clerk)?,
        b"tenant_mode" => choice(
            key,
            &["disabled", "optional_experimental", "required_experimental"],
            value,
            clerk,
        ),
        b"encryption_at_rest_mode" => choice(
            key,
            &["disabled", "domain_aware", "cluster_aware"],
            value,
            clerk,
        ),
        b"exclude" => excluded(value, clerk),
        b"storage_engine" | b"log_engine" | b"perpetual_storage_wiggle_engine" => {
            engine(key, value, clerk)
        }
        _ => Settings::new(),
    };
    Ok(settings)
}

fn named(mode: &[u8]) -> Settings {
    Engines::named(mode)
        .map(Engines::settings)
        .or_else(|| Redundancy::named(mode).map(Redundancy::settings))
        .or_else(|| RemoteRedundancy::named(mode).map(RemoteRedundancy::settings))
        .unwrap_or_default()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Token<'a> {
    New,
    Testing,
    Locked,
    Unchecked { key: &'a [u8], value: &'a [u8] },
    Chosen { key: &'a [u8], value: &'a [u8] },
    Named(&'a [u8]),
}

impl<'a> From<&'a [u8]> for Token<'a> {
    fn from(mode: &'a [u8]) -> Self {
        let unchecked = find(mode, b":=").map(|at| Self::Unchecked {
            key: &mode[..at],
            value: &mode[at + 2..],
        });
        let chosen = || {
            find(mode, b"=").map(|at| Self::Chosen {
                key: &mode[..at],
                value: &mode[at + 1..],
            })
        };
        match mode {
            b"new" => Self::New,
            b"tss" => Self::Testing,
            b"locked" => Self::Locked,
            _ => unchecked.or_else(chosen).unwrap_or(Self::Named(mode)),
        }
    }
}

pub fn settings_of(mode: &[u8], clerk: &impl Clerk) -> Result<Settings, Fault> {
    match Token::from(mode) {
        Token::New => Ok(only(b"initialized", &b"1"[..])),
        Token::Testing => Ok(only(b"istss", &b"1"[..])),
        Token::Locked => Ok([(Bytes::from_static(system::DATABASE_LOCKED), clerk.lock())].into()),
        Token::Unchecked { key, value } => Ok(only(key, Bytes::copy_from_slice(value))),
        Token::Chosen { key, value } => chosen(key, &Bytes::copy_from_slice(value), clerk),
        Token::Named(mode) => Ok(named(mode)),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Complaint {
    Conflicting = 1,
    Unknown = 2,
    Incomplete = 3,
}

fn guard_policy(settings: &mut Settings, policy: &[u8], replicas: &[u8]) -> Result<(), Fault> {
    let count = settings.get(&name(replicas)).cloned();
    let missing = count.filter(|_| !settings.contains_key(&name(policy)));
    if let Some(count) = missing {
        let count = leading(&count).ok_or(Fault::genuine(ErrorCode::UNKNOWN_ERROR))?;
        settings.insert(name(policy), encoded(Some(&zones(count as usize))));
    }
    Ok(())
}

fn for_testing(settings: &Settings) -> Result<Settings, Complaint> {
    let kept = |from: &[u8], to: &[u8]| {
        settings
            .get(&name(from))
            .map(|value| setting(to, value.clone()))
    };
    let count = kept(b"count", b"tss_count");
    let engine = kept(b"storage_engine", b"tss_storage_engine");
    let needed = match settings.contains_key(&name(b"initialized")) {
        true => 2,
        false => 1,
    };
    let kept = count.into_iter().chain(engine).collect::<Settings>();
    (kept.len() >= needed)
        .then_some(kept)
        .ok_or(Complaint::Incomplete)
}

fn merge(settings: &mut Settings, found: Settings, clerk: &impl Clerk) -> Result<(), Complaint> {
    found
        .into_iter()
        .try_for_each(|(key, value)| match settings.get(&key) {
            Some(existing) => {
                clerk.report(
                    Event::new(Severity::Alarm, c"ConflictingOption")
                        .by(Reporter::Nobody)
                        .detail(c"Option", &key)
                        .detail(c"Value", &value)
                        .detail(c"ExistingValue", existing),
                );
                Err(Complaint::Conflicting)
            }
            None => {
                settings.insert(key, value);
                Ok(())
            }
        })
}

fn gather(
    settings: &mut Settings,
    mode: &[u8],
    clerk: &impl Clerk,
) -> Result<Result<(), Complaint>, Fault> {
    let found = settings_of(mode, clerk)?;
    Ok(match found.is_empty() {
        true => {
            clerk.report(
                Event::new(Severity::Alarm, c"UnknownOption")
                    .by(Reporter::Nobody)
                    .detail(c"Option", mode),
            );
            Err(Complaint::Unknown)
        }
        false => merge(settings, found, clerk),
    })
}

pub fn build<'a>(
    modes: impl IntoIterator<Item = &'a [u8]>,
    settings: &mut Settings,
    clerk: &impl Clerk,
) -> Result<Result<(), Complaint>, Fault> {
    let gathered = modes
        .into_iter()
        .try_fold((), |(), mode| match gather(settings, mode, clerk) {
            Ok(Ok(())) => Ok(()),
            Ok(Err(complaint)) => Err(Ok(complaint)),
            Err(fault) => Err(Err(fault)),
        });
    match gathered {
        Err(Ok(complaint)) => Ok(Err(complaint)),
        Err(Err(fault)) => Err(fault),
        Ok(()) => {
            guard_policy(settings, b"storage_replication_policy", b"storage_replicas")?;
            guard_policy(settings, b"log_replication_policy", b"log_replicas")?;
            match settings.contains_key(&name(b"istss")) {
                false => Ok(Ok(())),
                true => Ok(for_testing(settings).map(|tested| *settings = tested)),
            }
        }
    }
}

pub fn is_complete(settings: &Settings) -> bool {
    [
        &b"log_replicas"[..],
        b"log_anti_quorum",
        b"storage_replicas",
        b"log_engine",
        b"storage_engine",
    ]
    .iter()
    .all(|key| settings.contains_key(&name(key)))
}
