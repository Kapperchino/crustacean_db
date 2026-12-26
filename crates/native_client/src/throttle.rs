use std::{collections::HashMap, ops::ControlFlow};

use bytes::Bytes;
use crustacean_ratekeeper::smoother::{Smoother, greater, lesser};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Priority {
    Batch,
    Default,
    Immediate,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Limit {
    pub rate: f64,
    pub expiration: f64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ThrottlePolicy {
    pub window: f64,
    pub recheck_interval: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gate {
    Open,
    Throttled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Pace {
    Assumed,
    Set,
}

#[derive(Clone, Debug)]
struct Throttle {
    limit: Limit,
    checked: f64,
    pace: Pace,
    rate: Smoother,
    released: Smoother,
}

impl Throttle {
    fn new(limit: Limit, window: f64, now: f64) -> Self {
        let mut rate = Smoother::new(window);
        rate.reset(limit.rate);
        Self {
            limit,
            checked: now,
            pace: Pace::Assumed,
            rate,
            released: Smoother::new(window),
        }
    }

    fn has_expired(&self, now: f64) -> bool {
        self.limit.expiration <= now
    }

    fn update(&mut self, limit: Limit, now: f64) {
        match (self.pace, self.has_expired(now)) {
            (Pace::Set, false) => self.rate.set_total(limit.rate, now),
            _ => self.rate.reset(limit.rate),
        }
        self.pace = Pace::Set;
        self.limit = limit;
    }

    fn duration(&self, window: f64, now: f64) -> f64 {
        let left = self.limit.expiration - now;
        match self.has_expired(now) {
            true => 0.0,
            false => {
                let capacity = (self.rate.estimate(now) - self.released.rate(now)) * window;
                match (capacity >= 1.0, self.limit.rate == 0.0) {
                    (true, _) => 0.0,
                    (false, true) => greater(0.0, left),
                    (false, false) => lesser(left, capacity / self.limit.rate),
                }
            }
        }
    }

    fn is_due(&self, policy: &ThrottlePolicy, now: f64) -> bool {
        self.checked < now - policy.recheck_interval
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Restraint {
    longest: f64,
    is_due: bool,
}

#[derive(Debug, Default)]
pub struct Throttles {
    tags: HashMap<(Priority, Bytes), Throttle>,
}

impl Throttles {
    fn forget_expired(&mut self, key: &(Priority, Bytes), now: f64) {
        self.tags
            .extract_if(|held, throttle| held == key && throttle.has_expired(now))
            .for_each(drop);
    }

    pub fn learn(
        &mut self,
        priority: Priority,
        tag: Bytes,
        limit: Option<Limit>,
        policy: &ThrottlePolicy,
        now: f64,
    ) {
        let key = (priority, tag);
        match limit {
            None => {
                self.tags.remove(&key);
            }
            Some(limit) => {
                self.tags
                    .entry(key)
                    .and_modify(|throttle| throttle.update(limit, now))
                    .or_insert_with(|| Throttle::new(limit, policy.window, now));
            }
        }
    }

    pub fn before_request(
        &mut self,
        priority: Priority,
        tags: &[Bytes],
        policy: &ThrottlePolicy,
        now: f64,
    ) -> Gate {
        let free = Restraint {
            longest: 0.0,
            is_due: false,
        };
        let restraint = tags.iter().fold(free, |restraint, tag| {
            let key = (priority, tag.clone());
            self.forget_expired(&key, now);
            self.tags.get(&key).map_or(restraint, |throttle| Restraint {
                longest: greater(restraint.longest, throttle.duration(policy.window, now)),
                is_due: throttle.is_due(policy, now),
            })
        });
        match restraint.longest > 0.0 && !restraint.is_due {
            true => Gate::Throttled,
            false => {
                self.each(priority, tags, |throttle| throttle.checked = now);
                Gate::Open
            }
        }
    }

    fn each(&mut self, priority: Priority, tags: &[Bytes], visit: impl Fn(&mut Throttle)) {
        tags.iter().for_each(|tag| {
            if let Some(throttle) = self.tags.get_mut(&(priority, tag.clone())) {
                visit(throttle);
            }
        });
    }

    pub fn after_reply(
        &mut self,
        priority: Priority,
        tags: &[Bytes],
        policy: &ThrottlePolicy,
        now: f64,
    ) -> Gate {
        let is_held = tags.iter().any(|tag| {
            let key = (priority, tag.clone());
            self.forget_expired(&key, now);
            self.tags
                .get(&key)
                .is_some_and(|throttle| throttle.duration(policy.window, now) > 0.0)
        });
        match is_held {
            true => Gate::Throttled,
            false => {
                self.each(priority, tags, |throttle| throttle.released.add(1.0, now));
                Gate::Open
            }
        }
    }

    pub fn pause(
        &self,
        priority: Priority,
        tags: &[Bytes],
        shortest: f64,
        policy: &ThrottlePolicy,
        now: f64,
    ) -> f64 {
        let throttles = tags
            .iter()
            .filter_map(|tag| self.tags.get(&(priority, tag.clone())));
        let longest = policy.recheck_interval;
        let pause = throttles.into_iter().try_fold(shortest, |pause, throttle| {
            let pause = greater(
                pause,
                lesser(longest, throttle.duration(policy.window, now)),
            );
            match pause == longest {
                true => ControlFlow::Break(pause),
                false => ControlFlow::Continue(pause),
            }
        });
        match pause {
            ControlFlow::Break(pause) | ControlFlow::Continue(pause) => pause,
        }
    }
}
