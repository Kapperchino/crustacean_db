use std::{
    fmt::{self, Display, Formatter},
    path::PathBuf,
    rc::Rc,
    time::Duration,
};

use crustacean_authorization::cache::Auditing;
use crustacean_grv_proxy::proxy::TagThrottling;
use crustacean_knobs::{
    book::{Knobs, Refusal},
    knob::Reading,
    table,
};
use crustacean_native_network::access::{AccessRules, Subnet, Tokens};
use crustacean_ratekeeper::backlog::Buffer;
use crustacean_runtime::event::{Event, Severity};
use crustacean_storage_server::intake::Limits;
use crustacean_tls::settings::{REFRESH_KNOB, Settings as Security};

use crate::{
    blob_worker::settings::BlobSettings, fast_restore::settings::RestoreSettings,
    honoured::HONOURED, key_proxy::settings::KeySettings,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Knob {
    pub name: String,
    pub value: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Common {
    pub name: &'static str,
    pub usual: String,
    pub wished: String,
}

impl Display for Common {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let Self {
            name,
            usual,
            wished,
        } = self;
        write!(
            formatter,
            "knob `{name}' must stay at {usual}, not `{wished}': every process of a cluster needs \
             the same value, and this program knows no other"
        )
    }
}

const COMMON: [Reading; 11] = [
    Reading::Switch(&table::PREFIX_COMPRESS_KVS_MEM_SNAPSHOTS),
    Reading::Whole(&table::REPLACE_CONTENTS_BYTES),
    Reading::Switch(&table::ENABLE_VERSION_VECTOR),
    Reading::Switch(&table::ENABLE_VERSION_VECTOR_TLOG_UNICAST),
    Reading::Switch(&table::ENABLE_VERSION_VECTOR_HA_OPTIMIZATION),
    Reading::Switch(&table::PROXY_USE_RESOLVER_PRIVATE_MUTATIONS),
    Reading::Switch(&table::ENABLE_MUTATION_CHECKSUM),
    Reading::Switch(&table::ENABLE_ACCUMULATIVE_CHECKSUM),
    Reading::Switch(&table::SHARD_ENCODE_LOCATION_METADATA),
    Reading::Switch(&table::TAG_ENCODE_KEY_SERVERS),
    Reading::Switch(&table::ENABLE_DD_PHYSICAL_SHARD),
];

fn differing<T: PartialEq + Display>(name: &'static str, usual: T, wished: T) -> Option<Common> {
    (usual != wished).then(|| Common {
        name,
        usual: usual.to_string(),
        wished: wished.to_string(),
    })
}

fn deviation(knobs: &Knobs, reading: &Reading) -> Option<Common> {
    match reading {
        Reading::Real(knob) => differing(knob.name, knob.usual, knobs.get(knob)),
        Reading::Whole(knob) => differing(knob.name, knob.usual, knobs.get(knob)),
        Reading::Switch(knob) => differing(knob.name, knob.usual, knobs.get(knob)),
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Tuning {
    pub conflict_window: i64,
    pub resolver_state_limit: i64,
    pub sample_unit: i64,
    pub sample_memory: f64,
    pub balance_interval: f64,
    pub balance_tolerance: i64,
    pub longest_version_step: i64,
    pub least_shard: i64,
    pub tag_throttling: TagThrottling,
    pub late_candidacy: f64,
    pub most_held_commits: i64,
    pub histogram_interval: f64,
    pub identity_interval: f64,
    pub identity_age: f64,
    pub least_space: i64,
    pub least_space_ratio: f64,
    pub storage_queue: Buffer,
    pub log_queue: Buffer,
    pub batch_storage_queue: Buffer,
    pub batch_log_queue: Buffer,
    pub spill_threshold: i64,
    pub spill_bytes: i64,
    pub storage_brake: Limits,
    pub certificate_refresh: Duration,
    pub access: AccessTuning,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct AccessTuning {
    pub tokens: Tokens,
    pub auditing: Auditing,
    pub remembered_tokens: usize,
    pub refresh_seconds: f64,
    pub most_key_bytes: i64,
}

impl From<&Knobs> for AccessTuning {
    fn from(knobs: &Knobs) -> Self {
        Self {
            tokens: match knobs.get(&table::ALLOW_TOKENLESS_TENANT_ACCESS) {
                true => Tokens::Waived,
                false => Tokens::Needed,
            },
            auditing: match knobs.get(&table::AUDIT_LOGGING_ENABLED) {
                true => Auditing::Every(knobs.get(&table::AUDIT_TIME_WINDOW)),
                false => Auditing::Disabled,
            },
            remembered_tokens: knobs.get(&table::TOKEN_CACHE_SIZE) as usize,
            refresh_seconds: knobs.get(&table::PUBLIC_KEY_FILE_REFRESH_INTERVAL_SECONDS) as f64,
            most_key_bytes: knobs.get(&table::PUBLIC_KEY_FILE_MAX_SIZE),
        }
    }
}

impl AccessTuning {
    pub fn rules(self, networks: Vec<Subnet>, key_file: Option<PathBuf>) -> AccessRules {
        AccessRules {
            networks,
            key_file,
            tokens: self.tokens,
            auditing: self.auditing,
            remembered_tokens: self.remembered_tokens,
            refresh_seconds: self.refresh_seconds,
            most_key_bytes: self.most_key_bytes,
        }
    }
}

impl From<&Knobs> for Tuning {
    fn from(knobs: &Knobs) -> Self {
        Self {
            conflict_window: knobs.get(&table::MAX_WRITE_TRANSACTION_LIFE_VERSIONS),
            resolver_state_limit: knobs.get(&table::RESOLVER_STATE_MEMORY_LIMIT),
            sample_unit: knobs.get(&table::KEY_BYTES_PER_SAMPLE),
            sample_memory: knobs.get(&table::SAMPLE_EXPIRATION_TIME),
            balance_interval: knobs.get(&table::MIN_BALANCE_TIME),
            balance_tolerance: knobs.get(&table::MIN_BALANCE_DIFFERENCE),
            longest_version_step: knobs.get(&table::MAX_READ_TRANSACTION_LIFE_VERSIONS),
            least_shard: knobs.get(&table::MIN_SHARD_BYTES),
            tag_throttling: match knobs.get(&table::ENFORCE_TAG_THROTTLING_ON_PROXIES) {
                true => TagThrottling::ByProxy,
                false => TagThrottling::ByClients,
            },
            late_candidacy: knobs.get(&table::WAIT_FOR_GOOD_RECRUITMENT_DELAY),
            most_held_commits: knobs.get(&table::COMMIT_BATCHES_MEM_BYTES_HARD_LIMIT),
            histogram_interval: knobs.get(&table::HISTOGRAM_REPORT_INTERVAL),
            identity_interval: knobs.get(&table::IDEMPOTENCY_IDS_CLEANER_POLLING_INTERVAL),
            identity_age: knobs.get(&table::IDEMPOTENCY_IDS_MIN_AGE_SECONDS),
            least_space: knobs.get(&table::MIN_AVAILABLE_SPACE),
            least_space_ratio: knobs.get(&table::MIN_AVAILABLE_SPACE_RATIO),
            storage_queue: Buffer {
                target: knobs.get(&table::TARGET_BYTES_PER_STORAGE_SERVER),
                spring: knobs.get(&table::SPRING_BYTES_STORAGE_SERVER),
            },
            log_queue: Buffer {
                target: knobs.get(&table::TARGET_BYTES_PER_TLOG),
                spring: knobs.get(&table::SPRING_BYTES_TLOG),
            },
            batch_storage_queue: Buffer {
                target: knobs.get(&table::TARGET_BYTES_PER_STORAGE_SERVER_BATCH),
                spring: knobs.get(&table::SPRING_BYTES_STORAGE_SERVER_BATCH),
            },
            batch_log_queue: Buffer {
                target: knobs.get(&table::TARGET_BYTES_PER_TLOG_BATCH),
                spring: knobs.get(&table::SPRING_BYTES_TLOG_BATCH),
            },
            spill_threshold: knobs.get(&table::TLOG_SPILL_THRESHOLD),
            spill_bytes: knobs.get(&table::REFERENCE_SPILL_UPDATE_STORAGE_BYTE_LIMIT),
            storage_brake: Limits {
                queue_bytes: knobs.get(&table::STORAGE_HARD_LIMIT_BYTES),
                spare_bytes: knobs.get(&table::STORAGE_HARD_LIMIT_BYTES_OVERAGE),
                spare_versions: knobs.get(&table::STORAGE_HARD_LIMIT_VERSION_OVERAGE),
            },
            certificate_refresh: Security::default().refresh,
            access: AccessTuning::from(knobs),
        }
    }
}

impl Default for Tuning {
    fn default() -> Self {
        Self::from(&Knobs::default())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Remark {
    Unknown(Knob),
    Unreadable(Knob),
    Ignored(Knob),
}

impl Display for Remark {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unknown(Knob { name, .. }) => {
                writeln!(formatter, "WARNING: Invalid knob option '{name}'")
            }
            Self::Unreadable(Knob { name, value }) => writeln!(
                formatter,
                "WARNING: Invalid value '{value}' for knob option '{name}'"
            ),
            Self::Ignored(_) => Ok(()),
        }
    }
}

impl Remark {
    pub fn event(&self) -> Event {
        let (kind, knob) = match self {
            Self::Unknown(knob) => (c"InvalidKnobName", knob),
            Self::Unreadable(knob) => (c"InvalidKnobValue", knob),
            Self::Ignored(knob) => (c"KnobIgnored", knob),
        };
        Event::new(Severity::Alarm, kind)
            .unnamed()
            .detail(c"Knob", knob.name.clone())
            .detail(c"Value", knob.value.clone())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Tuned {
    pub knobs: Rc<Knobs>,
    pub tuning: Tuning,
    pub keys: KeySettings,
    pub blobs: BlobSettings,
    pub restoring: RestoreSettings,
    pub remarks: Vec<Remark>,
}

#[derive(Default)]
struct Reader {
    knobs: Knobs,
    refresh: Option<Duration>,
    remarks: Vec<Remark>,
}

impl Reader {
    fn turn(mut self, knob: Knob) -> Self {
        let Knob { name, value } = &knob;
        let remark = match (self.knobs.turn(name, value), name.as_str()) {
            (_, REFRESH_KNOB) => {
                self.refresh = value.parse().ok().map(Duration::from_secs);
                None
            }
            (Err(Refusal::Unknown), _) => Some(Remark::Unknown(knob)),
            (Err(Refusal::Unreadable), _) => Some(Remark::Unreadable(knob)),
            (Ok(()), name) if HONOURED.contains(&name) => None,
            (Ok(()), _) => Some(Remark::Ignored(knob)),
        };
        self.remarks.extend(remark);
        self
    }
}

impl Tuned {
    pub fn by(knobs: Vec<Knob>) -> Result<Self, Common> {
        let Reader {
            knobs,
            refresh,
            remarks,
        } = knobs.into_iter().fold(Reader::default(), Reader::turn);
        let mut deviations = COMMON
            .iter()
            .filter_map(|reading| deviation(&knobs, reading));
        match deviations.next() {
            Some(common) => Err(common),
            None => {
                let tuning = Tuning::from(&knobs);
                Ok(Self {
                    tuning: Tuning {
                        certificate_refresh: refresh.unwrap_or(tuning.certificate_refresh),
                        ..tuning
                    },
                    keys: KeySettings::from(&knobs),
                    blobs: BlobSettings::from(&knobs),
                    restoring: RestoreSettings::from(&knobs),
                    knobs: Rc::new(knobs),
                    remarks,
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn knob(name: &str, value: &str) -> Knob {
        Knob {
            name: name.to_owned(),
            value: value.to_owned(),
        }
    }

    #[test]
    fn known_knobs_count_and_others_are_told() {
        let known = knob("min_balance_difference", "20000");
        let idle = knob("rocksdb_block_size", "1");
        let wrong = knob("min_balance_time", "soon");
        let strange = knob("no_such_knob", "1");
        let wished = [&known, &idle, &wrong, &strange].map(Clone::clone);
        let tuned = Tuned::by(wished.to_vec()).unwrap();
        assert_eq!(tuned.tuning.balance_tolerance, 20_000);
        assert_eq!(tuned.tuning.balance_interval, 0.2);
        assert_eq!(
            tuned.remarks,
            [
                Remark::Ignored(idle),
                Remark::Unreadable(wrong),
                Remark::Unknown(strange)
            ]
        );
    }

    #[test]
    fn a_knob_of_the_whole_cluster_keeps_its_value() {
        let compression = |value| knob("prefix_compress_kvs_mem_snapshots", value);
        ["true", "1"].iter().for_each(|value| {
            let tuned = Tuned::by(vec![compression(value)]).unwrap();
            assert_eq!(tuned.tuning, Tuning::default());
        });
        let common = Tuned::by(vec![compression("false")]).unwrap_err();
        assert_eq!(
            (common.usual, common.wished),
            ("true".into(), "false".into())
        );
        assert!(Tuned::by(vec![knob("replace_contents_bytes", "100000")]).is_ok());
        assert!(Tuned::by(vec![knob("enable_version_vector", "true")]).is_err());
    }

    #[test]
    fn settings_that_depend_on_others_follow_them() {
        let wished = vec![knob("global_tag_throttling", "false")];
        let tuned = Tuned::by(wished).unwrap();
        assert_eq!(tuned.tuning.tag_throttling, TagThrottling::ByClients);
        assert_eq!(tuned.tuning.conflict_window, 5_000_000);
    }
}
