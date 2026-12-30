use bytes::Bytes;
use crustacean_backup::wire::Reader;
use crustacean_management::{
    change::{Blueprint, Engine, Migration, Region as Planned, Spread},
    compatibility::{Encryption, Tenancy},
    database_configuration::{
        Assignment, Configuration, Fitness, Locality, Numbers, Policies, Proxies, Region, Usual,
    },
    mode::{PREFIX, Settings},
    number::lenient,
    region_document::{Placement, RegionPlan},
    replication::Layout,
};
use crustacean_runtime::{fault::Fault, host::Host};

const UNSET: i32 = -1;
const NO_ENGINE: i32 = 8;
const NO_WIGGLE_ENGINE: i32 = 7;
const LOG_VERSION: i32 = 6;
const LOG_SPILL: i32 = 2;
const NO_MIGRATION: i32 = 1;
const ANYWHERE: &[u8] = b"0";
const TENANT_MODE: &[u8] = b"\xff/conf/tenant_mode";
const PROXY_COUNTS: [&[u8]; 3] = [
    b"\xff/conf/commit_proxies",
    b"\xff/conf/grv_proxies",
    b"\xff/conf/proxies",
];

fn untold(usual: &Usual) -> Numbers {
    Numbers {
        initialized: 0,
        commit_proxies: UNSET,
        read_version_proxies: UNSET,
        resolvers: UNSET,
        logs: UNSET,
        usual_commit_proxies: usual.commit_proxies,
        usual_read_version_proxies: usual.read_version_proxies,
        usual_resolvers: usual.resolvers,
        usual_logs: usual.logs,
        log_replicas: UNSET,
        log_anti_quorum: UNSET,
        log_version: LOG_VERSION,
        log_engine: NO_ENGINE,
        log_spill: LOG_SPILL,
        storage_replicas: UNSET,
        storage_engine: NO_ENGINE,
        test_storages: 0,
        test_engine: NO_ENGINE,
        log_routers: UNSET,
        remote_logs: UNSET,
        remote_log_replicas: 0,
        usable_regions: 1,
        repopulate_anti_quorum: 0,
        backup_workers: 0,
        wiggle_speed: 0,
        wiggle_engine: NO_WIGGLE_ENGINE,
        migration: NO_MIGRATION,
        blob_granules: 0,
        tenant_mode: 0,
        encryption_mode: 0,
    }
}

#[derive(Clone, Debug)]
pub struct Plan {
    usual: Usual,
    configuration: Configuration,
    wiggle_locality: Bytes,
    rows: Settings,
}

fn is_word(byte: &u8) -> bool {
    byte.is_ascii_alphanumeric() || *byte == b'_'
}

fn is_locality(pair: &[u8]) -> bool {
    let parts: Vec<&[u8]> = pair.split(|byte| *byte == b':').collect();
    let is_value = |byte: &u8| is_word(byte) || matches!(byte, b'-' | b'.');
    match parts[..] {
        [name, value] => {
            !name.is_empty()
                && !value.is_empty()
                && name.iter().all(is_word)
                && value.iter().all(is_value)
        }
        _ => false,
    }
}

pub fn is_locality_filter(filter: &[u8]) -> bool {
    filter == ANYWHERE || filter.split(|byte| *byte == b';').all(is_locality)
}

fn policy(reader: &mut Reader<'_>) -> Result<String, Fault> {
    match reader.text()? {
        b"One" => Ok("1".to_owned()),
        b"Across" => {
            let attribute = String::from_utf8_lossy(reader.text()?).into_owned();
            let count = reader.i32()?;
            Ok(format!("{attribute}^{count} x {}", policy(reader)?))
        }
        b"And" => {
            let count = reader.i32()?;
            let parts = (0..count).map(|_| policy(reader));
            let parts: Vec<String> = parts.collect::<Result<_, _>>()?;
            Ok(format!("({})", parts.join(" & ")))
        }
        _ => Err(Fault::violated("a stored policy has a known kind")),
    }
}

fn stored_policy(value: &[u8]) -> Result<Option<String>, Fault> {
    policy(&mut Reader::versioned(value)?).map(Some)
}

fn over_zones(zones: i32) -> Option<String> {
    (zones > 0).then(|| format!("zoneid^{zones} x 1"))
}

fn satellite_policy(placement: Placement) -> Option<String> {
    let zones = match placement.zones {
        0 => None,
        1 => Some("1".to_owned()),
        zones => over_zones(zones),
    };
    zones.map(|zones| match placement.datacenters {
        0 => zones,
        datacenters => format!("dcid^{datacenters} x {zones}"),
    })
}

fn regions(value: &[u8]) -> Vec<Region> {
    let document = Reader::versioned(value).and_then(|mut reader| reader.text());
    let plans = document.ok().map(RegionPlan::all).and_then(Result::ok);
    let region = |plan: RegionPlan| Region {
        datacenter: plan.datacenter,
        priority: plan.priority,
        satellite_logs: plan.satellite_logs,
        spread: plan.redundancy.spread,
        fallback: plan.redundancy.fallback,
        policy: satellite_policy(plan.redundancy.placement),
        fallback_policy: satellite_policy(plan.redundancy.fallback_placement),
        satellites: plan.satellites,
    };
    plans.unwrap_or_default().into_iter().map(region).collect()
}

impl Plan {
    pub fn stored(host: &impl Host, usual: &Usual, rows: &[(Bytes, Bytes)]) -> Result<Self, Fault> {
        let empty = Self {
            usual: *usual,
            configuration: Configuration {
                numbers: untold(usual),
                policies: Policies::default(),
                regions: Vec::new(),
            },
            wiggle_locality: Bytes::from_static(ANYWHERE),
            rows: Settings::new(),
        };
        let mut plan = rows
            .iter()
            .try_fold(empty, |plan, (key, value)| plan.with(host, key, value))?;
        plan.settle_policies();
        Ok(plan)
    }

    pub fn renewed(&self, host: &impl Host, rows: &[(Bytes, Bytes)]) -> Result<Self, Fault> {
        Self::stored(host, &self.usual, rows)
    }

    pub fn usual(&self) -> &Usual {
        &self.usual
    }

    pub fn with(mut self, host: &impl Host, key: &Bytes, value: &Bytes) -> Result<Self, Fault> {
        self.rows.insert(key.clone(), value.clone());
        let name = key.strip_prefix(PREFIX).unwrap_or(key);
        let Configuration {
            numbers,
            policies,
            regions: places,
        } = &mut self.configuration;
        match numbers.assign(name, value) {
            Assignment::Refused | Assignment::Done => {}
            Assignment::SplitProxies => {
                let stored = PROXY_COUNTS.map(|name| {
                    let count = self.rows.get(name);
                    count.map_or(UNSET, |count| lenient(count))
                });
                let [commit, read_version, both] = stored;
                let proxies = Proxies {
                    commit,
                    read_version,
                    both,
                };
                numbers.split_proxies(host, proxies, &self.usual);
            }
            Assignment::StoragePolicy => policies.storage = stored_policy(value)?,
            Assignment::LogPolicy => policies.log = stored_policy(value)?,
            Assignment::RemoteLogPolicy => policies.remote_log = stored_policy(value)?,
            Assignment::Regions => *places = regions(value),
            Assignment::WiggleLocality => {
                if is_locality_filter(value) {
                    self.wiggle_locality = value.clone();
                }
            }
            Assignment::TenantMode => numbers.tenant_mode = lenient(value),
            Assignment::EncryptionMode => numbers.encryption_mode = lenient(value),
        }
        Ok(self)
    }

    fn settle_policies(&mut self) {
        let Configuration {
            numbers,
            policies,
            regions,
        } = &mut self.configuration;
        let chosen = |policy: Option<String>, zones: i32| policy.or_else(|| over_zones(zones));
        policies.storage = chosen(policies.storage.take(), numbers.storage_replicas);
        policies.log = chosen(policies.log.take(), numbers.log_replicas);
        policies.remote_log = chosen(policies.remote_log.take(), numbers.remote_log_replicas);
        regions.iter_mut().for_each(|region| {
            region.policy = chosen(region.policy.take(), region.spread.replicas);
            region.fallback_policy =
                chosen(region.fallback_policy.take(), region.fallback.replicas);
        });
    }

    pub fn configuration(&self) -> &Configuration {
        &self.configuration
    }

    pub fn rows(&self) -> &Settings {
        &self.rows
    }

    pub fn is_valid(&self) -> bool {
        let locality = match is_locality_filter(&self.wiggle_locality) {
            true => Locality::Readable,
            false => Locality::Unreadable,
        };
        self.configuration.fitness(locality) == Fitness::Valid
    }

    fn tenancy(&self) -> Tenancy {
        Tenancy::from_code(self.configuration.numbers.tenant_mode)
    }

    pub fn may_become(&self, host: &impl Host, next: &Self, changes: &Settings) -> bool {
        let encryption = Encryption::from_code(self.configuration.numbers.encryption_mode);
        let asked = changes.get(TENANT_MODE);
        let suits =
            asked.is_none_or(|mode| encryption.suits(host, Tenancy::from_code(lenient(mode))));
        next.is_valid() && suits && self.tenancy().may_become(host, next.tenancy())
    }

    pub fn layout(&self) -> Layout {
        let Configuration {
            numbers, regions, ..
        } = &self.configuration;
        Layout {
            datacenters: regions
                .iter()
                .map(|region| region.datacenter.clone())
                .collect(),
            usable_regions: numbers.usable_regions,
            team_size: numbers.storage_replicas,
        }
    }

    pub fn blueprint(&self) -> Blueprint {
        let Configuration {
            numbers,
            policies,
            regions,
        } = &self.configuration;
        let spans = policies
            .log
            .as_ref()
            .is_some_and(|log| log.contains("dcid^"));
        let planned = |region: &Region| Planned {
            datacenter: region.datacenter.clone(),
            priority: region.priority,
            satellite_logs: region.spread.replicas,
            satellites: region
                .satellites
                .iter()
                .map(|satellite| satellite.datacenter.clone())
                .collect(),
        };
        Blueprint {
            regions: regions.iter().map(planned).collect(),
            usable_regions: numbers.usable_regions,
            replicas: numbers.storage_replicas.max(numbers.log_replicas),
            log_spread: match spans {
                true => Spread::AcrossDatacenters,
                false => Spread::Local,
            },
            engine: Engine(numbers.storage_engine),
            migration: Migration(numbers.migration),
            wiggle_speed: numbers.wiggle_speed,
            tenancy: self.tenancy(),
        }
    }
}
