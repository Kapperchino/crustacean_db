use std::str::FromStr;

use crustacean_grv_proxy::proxy::TagThrottling;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Knob {
    pub name: String,
    pub value: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    Unsupported,
    Unreadable,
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
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            conflict_window: 5_000_000,
            resolver_state_limit: 1_000_000,
            sample_unit: 20_000,
            sample_memory: 1.0,
            balance_interval: 0.2,
            balance_tolerance: 1_000_000,
            longest_version_step: 5_000_000,
            least_shard: 10_000_000,
            tag_throttling: TagThrottling::ByProxy,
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
    pub fn adjusted(self, Knob { name, value }: &Knob) -> Result<Self, Refusal> {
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
    pub fn by(knobs: Vec<Knob>) -> Result<Self, Knob> {
        knobs.into_iter().try_fold(Self::default(), |tuned, knob| {
            let Self {
                tuning,
                mut ignored,
            } = tuned;
            match tuning.adjusted(&knob) {
                Ok(tuning) => Ok(Self { tuning, ignored }),
                Err(Refusal::Unreadable) => Err(knob),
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
        assert_eq!(Tuned::by(vec![wrong.clone()]), Err(wrong));
    }
}
