use std::cell::RefCell;

use bytes::Bytes;
use crustacean_native_client::throttle::{Gate, Limit, Priority, ThrottlePolicy, Throttles};
use crustacean_wire::interface::proxy::{GetReadVersionReply, TagCount};

use crate::versions::Urgency;

pub struct Restraint {
    throttles: RefCell<Throttles>,
    policy: ThrottlePolicy,
}

fn priority(urgency: Urgency) -> Priority {
    match urgency {
        Urgency::Batch => Priority::Batch,
        Urgency::Default => Priority::Default,
        Urgency::Immediate => Priority::Immediate,
    }
}

impl Restraint {
    pub fn new(policy: ThrottlePolicy) -> Self {
        Self {
            throttles: RefCell::default(),
            policy,
        }
    }

    pub fn learn(
        &self,
        urgency: Urgency,
        asked: &[TagCount],
        reply: &GetReadVersionReply,
        now: f64,
    ) {
        let mut throttles = self.throttles.borrow_mut();
        asked.iter().for_each(|TagCount { tag, .. }| {
            let mut known = reply.tag_throttles.iter();
            let limit = known
                .find(|throttle| throttle.tag == *tag)
                .map(|throttle| Limit {
                    rate: throttle.limits.tps_rate,
                    expiration: now + throttle.limits.expiration,
                });
            throttles.learn(priority(urgency), tag.clone(), limit, &self.policy, now);
        });
    }

    pub fn before_request(&self, urgency: Urgency, tags: &[Bytes], now: f64) -> Gate {
        let mut throttles = self.throttles.borrow_mut();
        throttles.before_request(priority(urgency), tags, &self.policy, now)
    }

    pub fn after_reply(&self, urgency: Urgency, tags: &[Bytes], now: f64) -> Gate {
        let mut throttles = self.throttles.borrow_mut();
        throttles.after_reply(priority(urgency), tags, &self.policy, now)
    }

    pub fn pause(&self, urgency: Urgency, tags: &[Bytes], shortest: f64, now: f64) -> f64 {
        let throttles = self.throttles.borrow();
        throttles.pause(priority(urgency), tags, shortest, &self.policy, now)
    }
}

#[cfg(test)]
mod tests {
    use crustacean_core::version::Version;
    use crustacean_wire::{
        domain::Flag,
        interface::{
            common::VersionVector,
            proxy::{TagThrottle, ThrottleLimits},
        },
        uid::Uid,
    };

    use super::*;
    use crate::tuning::Tuning;

    fn reply(tag_throttles: Vec<TagThrottle>) -> GetReadVersionReply {
        GetReadVersionReply {
            process_busy_time: 0,
            version: Version(1),
            locked: Flag::Off,
            metadata_version: None,
            tag_throttles,
            mid_shard_size: 0,
            default_throttled: Flag::Off,
            batch_throttled: Flag::Off,
            version_vector: VersionVector::at(Version::NONE),
            proxy: Uid::default(),
            tag_throttled_duration: 0.0,
        }
    }

    #[test]
    fn a_throttle_holds_until_it_expires_or_is_lifted() {
        let restraint = Restraint::new(Tuning::default().throttling);
        let tag = Bytes::from("slow");
        let asked = [TagCount {
            tag: tag.clone(),
            count: 1,
        }];
        let stopped = reply(vec![TagThrottle {
            tag: tag.clone(),
            limits: ThrottleLimits {
                tps_rate: 0.0,
                expiration: 3.0,
            },
        }]);
        let gate = |urgency, now| restraint.before_request(urgency, &[tag.clone()], now);
        restraint.learn(Urgency::Default, &asked, &stopped, 10.0);
        assert_eq!(gate(Urgency::Default, 11.0), Gate::Throttled);
        assert_eq!(gate(Urgency::Batch, 11.0), Gate::Open);
        assert_eq!(gate(Urgency::Default, 13.5), Gate::Open);
        restraint.learn(Urgency::Default, &asked, &stopped, 20.0);
        restraint.learn(Urgency::Default, &asked, &reply(Vec::new()), 20.5);
        assert_eq!(gate(Urgency::Default, 21.0), Gate::Open);
    }
}
