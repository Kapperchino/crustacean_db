use std::{
    fmt::{self, Display, Formatter},
    str::FromStr,
    time::Duration,
};

use crustacean_grv_proxy::proxy::TagThrottling;
use crustacean_ratekeeper::backlog::Buffer;
use crustacean_storage_server::intake::Limits;
use crustacean_tls::settings::{REFRESH_KNOB, Settings as Security};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Knob {
    pub name: String,
    pub value: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    Unsupported,
    Unreadable,
    Common(&'static str),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rejected {
    pub knob: Knob,
    pub refusal: Refusal,
}

impl Display for Rejected {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let Knob { name, value } = &self.knob;
        match self.refusal {
            Refusal::Common(usual) => write!(
                formatter,
                "knob `{name}' must stay at {usual}, not `{value}': every process of a cluster \
                 needs the same value, and this program knows no other"
            ),
            Refusal::Unsupported | Refusal::Unreadable => {
                write!(formatter, "invalid value `{value}' for knob `{name}'")
            }
        }
    }
}

struct Common {
    name: &'static str,
    usual: &'static str,
    number: f64,
}

impl Common {
    const fn on(name: &'static str) -> Self {
        Self {
            name,
            usual: "true",
            number: 1.0,
        }
    }

    const fn off(name: &'static str) -> Self {
        Self {
            name,
            usual: "false",
            number: 0.0,
        }
    }

    fn admits(&self, value: &str) -> bool {
        let number = match value {
            "true" => Some(1.0),
            "false" => Some(0.0),
            value => value.parse().ok(),
        };
        number == Some(self.number)
    }
}

const COMMON: [Common; 8] = [
    Common::on("prefix_compress_kvs_mem_snapshots"),
    Common {
        name: "replace_contents_bytes",
        usual: "100000",
        number: 1e5,
    },
    Common::off("enable_version_vector"),
    Common::off("enable_version_vector_tlog_unicast"),
    Common::off("enable_version_vector_ha_optimization"),
    Common::off("proxy_use_resolver_private_mutations"),
    Common::off("enable_mutation_checksum"),
    Common::off("enable_accumulative_checksum"),
];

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
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            storage_brake: Limits {
                queue_bytes: 1_500_000_000,
                spare_bytes: 5_000_000,
                spare_versions: 250_000,
            },
            conflict_window: 5_000_000,
            resolver_state_limit: 1_000_000,
            sample_unit: 20_000,
            sample_memory: 1.0,
            balance_interval: 0.2,
            balance_tolerance: 1_000_000,
            longest_version_step: 5_000_000,
            least_shard: 10_000_000,
            tag_throttling: TagThrottling::ByProxy,
            late_candidacy: 1.0,
            histogram_interval: 300.0,
            identity_interval: 10.0,
            identity_age: 604_800.0,
            least_space: 100_000_000,
            least_space_ratio: 0.05,
            storage_queue: Buffer {
                target: 1_000_000_000,
                spring: 100_000_000,
            },
            log_queue: Buffer {
                target: 2_400_000_000,
                spring: 400_000_000,
            },
            batch_storage_queue: Buffer {
                target: 750_000_000,
                spring: 100_000_000,
            },
            batch_log_queue: Buffer {
                target: 1_400_000_000,
                spring: 300_000_000,
            },
            spill_threshold: 1_500_000_000,
            spill_bytes: 20_000_000,
            certificate_refresh: Security::default().refresh,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Tuned {
    pub tuning: Tuning,
    pub ignored: Vec<Knob>,
}

fn enforcement(value: &str) -> Result<TagThrottling, Refusal> {
    match value {
        "true" | "1" => Ok(TagThrottling::ByProxy),
        "false" | "0" => Ok(TagThrottling::ByClients),
        _ => Err(Refusal::Unreadable),
    }
}

fn read<T: FromStr>(value: &str) -> Result<T, Refusal> {
    value.parse().map_err(|_| Refusal::Unreadable)
}

impl Tuning {
    fn adjusted(self, knob: &Knob) -> Result<Self, Refusal> {
        let common = COMMON.iter().find(|common| common.name == knob.name);
        match common {
            None => self.with(knob),
            Some(common) if common.admits(&knob.value) => Ok(self),
            Some(common) => Err(Refusal::Common(common.usual)),
        }
    }

    fn with(self, Knob { name, value }: &Knob) -> Result<Self, Refusal> {
        match name.as_str() {
            "max_write_transaction_life_versions" => read(value).map(|conflict_window| Self {
                conflict_window,
                ..self
            }),
            "resolver_state_memory_limit" => read(value).map(|resolver_state_limit| Self {
                resolver_state_limit,
                ..self
            }),
            "key_bytes_per_sample" => read(value).map(|sample_unit| Self {
                sample_unit,
                ..self
            }),
            "sample_expiration_time" => read(value).map(|sample_memory| Self {
                sample_memory,
                ..self
            }),
            "min_balance_time" => read(value).map(|balance_interval| Self {
                balance_interval,
                ..self
            }),
            "min_balance_difference" => read(value).map(|balance_tolerance| Self {
                balance_tolerance,
                ..self
            }),
            "max_read_transaction_life_versions" => read(value).map(|longest_version_step| Self {
                longest_version_step,
                ..self
            }),
            "min_shard_bytes" => read(value).map(|least_shard| Self {
                least_shard,
                ..self
            }),
            "wait_for_good_recruitment_delay" => read(value).map(|late_candidacy| Self {
                late_candidacy,
                ..self
            }),
            "histogram_report_interval" => read(value).map(|histogram_interval| Self {
                histogram_interval,
                ..self
            }),
            "idempotency_ids_cleaner_polling_interval" => {
                read(value).map(|identity_interval| Self {
                    identity_interval,
                    ..self
                })
            }
            "idempotency_ids_min_age_seconds" => read(value).map(|identity_age| Self {
                identity_age,
                ..self
            }),
            REFRESH_KNOB => read(value).map(|seconds| Self {
                certificate_refresh: Duration::from_secs(seconds),
                ..self
            }),
            "min_available_space" => read(value).map(|least_space| Self {
                least_space,
                ..self
            }),
            "min_available_space_ratio" => read(value).map(|least_space_ratio| Self {
                least_space_ratio,
                ..self
            }),
            "target_bytes_per_storage_server" => read(value).map(|target| Self {
                storage_queue: Buffer {
                    target,
                    ..self.storage_queue
                },
                ..self
            }),
            "spring_bytes_storage_server" => read(value).map(|spring| Self {
                storage_queue: Buffer {
                    spring,
                    ..self.storage_queue
                },
                ..self
            }),
            "target_bytes_per_tlog" => read(value).map(|target| Self {
                log_queue: Buffer {
                    target,
                    ..self.log_queue
                },
                ..self
            }),
            "spring_bytes_tlog" => read(value).map(|spring| Self {
                log_queue: Buffer {
                    spring,
                    ..self.log_queue
                },
                ..self
            }),
            "target_bytes_per_storage_server_batch" => read(value).map(|target| Self {
                batch_storage_queue: Buffer {
                    target,
                    ..self.batch_storage_queue
                },
                ..self
            }),
            "spring_bytes_storage_server_batch" => read(value).map(|spring| Self {
                batch_storage_queue: Buffer {
                    spring,
                    ..self.batch_storage_queue
                },
                ..self
            }),
            "target_bytes_per_tlog_batch" => read(value).map(|target| Self {
                batch_log_queue: Buffer {
                    target,
                    ..self.batch_log_queue
                },
                ..self
            }),
            "spring_bytes_tlog_batch" => read(value).map(|spring| Self {
                batch_log_queue: Buffer {
                    spring,
                    ..self.batch_log_queue
                },
                ..self
            }),
            "storage_hard_limit_bytes" => read(value).map(|queue_bytes| Self {
                storage_brake: Limits {
                    queue_bytes,
                    ..self.storage_brake
                },
                ..self
            }),
            "storage_hard_limit_bytes_overage" => read(value).map(|spare_bytes| Self {
                storage_brake: Limits {
                    spare_bytes,
                    ..self.storage_brake
                },
                ..self
            }),
            "storage_hard_limit_version_overage" => read(value).map(|spare_versions| Self {
                storage_brake: Limits {
                    spare_versions,
                    ..self.storage_brake
                },
                ..self
            }),
            "tlog_spill_threshold" => read(value).map(|spill_threshold| Self {
                spill_threshold,
                ..self
            }),
            "reference_spill_update_storage_byte_limit" => read(value).map(|spill_bytes| Self {
                spill_bytes,
                ..self
            }),
            "global_tag_throttling" | "enforce_tag_throttling_on_proxies" => enforcement(value)
                .map(|tag_throttling| Self {
                    tag_throttling,
                    ..self
                }),
            _ => Err(Refusal::Unsupported),
        }
    }
}

impl Tuned {
    pub fn by(knobs: Vec<Knob>) -> Result<Self, Rejected> {
        knobs.into_iter().try_fold(Self::default(), |tuned, knob| {
            let Self {
                tuning,
                mut ignored,
            } = tuned;
            match tuning.adjusted(&knob) {
                Ok(tuning) => Ok(Self { tuning, ignored }),
                Err(refusal @ (Refusal::Unreadable | Refusal::Common(_))) => {
                    Err(Rejected { knob, refusal })
                }
                Err(Refusal::Unsupported) => {
                    ignored.push(knob);
                    Ok(Self { tuning, ignored })
                }
            }
        })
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
        let other = knob("tlog_message_block_bytes", "1");
        let tuned = Tuned::by(vec![known, other.clone()]).unwrap();
        assert_eq!(tuned.tuning.balance_tolerance, 20_000);
        assert_eq!(tuned.ignored, [other]);
        let wrong = knob("min_balance_time", "soon");
        let refusal = Refusal::Unreadable;
        let rejected = Rejected {
            knob: wrong.clone(),
            refusal,
        };
        assert_eq!(Tuned::by(vec![wrong]), Err(rejected));
    }

    #[test]
    fn a_knob_of_the_whole_cluster_keeps_its_value() {
        let compression = |value| knob("prefix_compress_kvs_mem_snapshots", value);
        ["true", "1"].iter().for_each(|value| {
            let tuned = Tuned::by(vec![compression(value)]).unwrap();
            assert_eq!(tuned, Tuned::default());
        });
        let rejected = Tuned::by(vec![compression("false")]).unwrap_err();
        assert_eq!(rejected.refusal, Refusal::Common("true"));
        assert!(Tuned::by(vec![knob("replace_contents_bytes", "1e5")]).is_ok());
        assert!(Tuned::by(vec![knob("enable_version_vector", "true")]).is_err());
    }
}
