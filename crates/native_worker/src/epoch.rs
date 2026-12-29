use crustacean_log_system::{
    liveness::{Assembly, Majority, confirm},
    policy::{Across, Policy},
    roster::{Attributes, Roster},
};
use crustacean_native_network::{service::Place, station::NativeNetwork};
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::LocalityData,
        log::TLogConfirmRunningRequest,
        log_system::{LogSystemConfig, TLogSet},
        replication::ReplicationPolicy,
    },
    uid::Uid,
};
use futures::{FutureExt, future::try_join_all};

use crate::insistence::{insist, unless_gone};

struct LogSet {
    network: NativeNetwork,
    logs: Vec<Option<Place>>,
    roster: Roster,
    mark: Option<Uid>,
}

pub fn policy(wire: &ReplicationPolicy) -> Option<Policy> {
    match wire {
        ReplicationPolicy::Unset => None,
        ReplicationPolicy::One => Some(Policy::One),
        ReplicationPolicy::Across {
            count,
            attribute,
            each,
        } => Some(Policy::Across(Box::new(Across {
            attribute: attribute.clone(),
            count: *count as usize,
            each: policy(each)?,
        }))),
        ReplicationPolicy::All(policies) => {
            let policies = policies.iter().map(policy);
            policies.collect::<Option<_>>().map(Policy::All)
        }
    }
}

pub fn attributes(locality: &LocalityData) -> Attributes {
    let entries = locality.entries.iter();
    entries
        .map(|entry| (entry.key.clone(), entry.value.clone()))
        .collect()
}

impl LogSet {
    fn new(network: &NativeNetwork, set: &TLogSet, mark: Option<Uid>) -> Result<Self, Fault> {
        let policy = policy(&set.policy)
            .ok_or_else(|| Fault::violated("a set of log servers has a policy"))?;
        let localities: Vec<Attributes> = set.localities.iter().map(attributes).collect();
        let logs = set.logs.iter().map(|log| {
            let interface = log.interface.as_ref();
            interface.map(|log| network.station().place(&log.confirm_running()))
        });
        Ok(Self {
            network: network.clone(),
            logs: logs.collect(),
            roster: Roster::new(policy, &localities),
            mark,
        })
    }
}

impl Assembly for LogSet {
    fn calls(&self) -> Vec<Option<Operation<()>>> {
        let calls = self.logs.iter().map(|log| {
            let (network, debug_id) = (self.network.clone(), self.mark);
            log.map(|log| {
                async move {
                    let request = |reply| TLogConfirmRunningRequest { debug_id, reply };
                    let answer = insist(network, log, request).await;
                    unless_gone(answer).await.map(drop)
                }
                .boxed_local()
            })
        });
        calls.collect()
    }

    fn suffices(&self, present: &[usize]) -> bool {
        self.roster.satisfied_by(present)
    }
}

pub async fn confirm_epoch(
    network: &NativeNetwork,
    logs: &LogSystemConfig,
    mark: Option<Uid>,
) -> Result<(), Fault> {
    let sets = logs.log_sets.iter();
    let local = sets.filter(|set| set.is_local == Flag::On && !set.logs.is_empty());
    let confirming = local.map(async |set| {
        let majority = Majority {
            replication: set.replication_factor as usize,
            anti_quorum: set.write_anti_quorum as usize,
        };
        confirm(LogSet::new(network, set, mark)?, majority).await
    });
    try_join_all(confirming).await.map(drop)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_policy_keeps_its_meaning() {
        let zones = |count| ReplicationPolicy::Across {
            count,
            attribute: "zoneid".into(),
            each: Box::new(ReplicationPolicy::One),
        };
        let place = |zone: &'static str| -> Attributes {
            [("zoneid".into(), Some(zone.into()))].into_iter().collect()
        };
        let servers = [place("a"), place("a"), place("b")];
        let roster = Roster::new(policy(&zones(2)).unwrap(), &servers);
        assert!(!roster.satisfied_by(&[0, 1]));
        assert!(roster.satisfied_by(&[1, 2]));
        let both = ReplicationPolicy::All(vec![zones(2), ReplicationPolicy::One]);
        assert!(Roster::new(policy(&both).unwrap(), &servers).satisfied_by(&[0, 2]));
        assert_eq!(policy(&ReplicationPolicy::Unset), None);
    }
}
