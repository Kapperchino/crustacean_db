use std::{collections::BTreeMap, ops::ControlFlow};

use crustacean_runtime::{
    event::Event,
    host::{Host, Odds, Site},
};

use crate::{
    limit::{ClientLimits, TagLimit, Urgency},
    smoother::{Smoother, lesser},
    table::Table,
    tag::Tag,
};

const LINGERING: Site = Site {
    component: "RkTagThrottleCollection",
    number: 1,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Automation {
    Disabled,
    Enabled,
}

impl Automation {
    pub fn encoded(self) -> &'static [u8] {
        match self {
            Self::Disabled => b"0",
            Self::Enabled => b"1",
        }
    }
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct AutoKnobs {
    pub smoothing_window: f64,
    pub most_tags: i64,
    pub aggregation_time: f64,
    pub update_interval: f64,
    pub duration: f64,
    pub ramp_up_time: f64,
    pub target_busyness: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Grant {
    Withheld,
    Issued,
}

#[derive(Clone, Debug)]
struct Throttle {
    limit: TagLimit,
    granted: Smoother,
    created: f64,
    updated: f64,
    reduced: f64,
    grant: Grant,
}

impl Throttle {
    fn new(window: f64, now: f64) -> Self {
        Self {
            limit: TagLimit::default(),
            granted: Smoother::new(window),
            created: now,
            updated: 0.0,
            reduced: now,
            grant: Grant::Withheld,
        }
    }

    fn is_live(&self, now: f64) -> bool {
        self.limit.expiration > now
    }

    fn client_rate(&mut self, requested: Option<f64>, now: f64) -> Option<f64> {
        let target = self.is_live(now).then(|| self.target_rate(requested, now));
        match (target, self.grant) {
            (None, _) => self.grant = Grant::Withheld,
            (Some(f64::MAX), _) => self.grant = Grant::Withheld,
            (Some(target), Grant::Withheld) => {
                self.granted.reset(target);
                self.grant = Grant::Issued;
            }
            (Some(target), Grant::Issued) => self.granted.set_total(target, now),
        }
        target.map(|target| match self.grant {
            Grant::Withheld => target,
            Grant::Issued => {
                let rate = self.granted.estimate(now);
                assert!(rate >= 0.0, "clients are given a usable rate");
                rate
            }
        })
    }

    fn target_rate(&self, requested: Option<f64>, now: f64) -> f64 {
        let limit = self.limit.rate;
        match (self.grant, requested) {
            (Grant::Issued, Some(requested)) if limit != 0.0 && requested != 0.0 => {
                lesser(limit, (limit / requested) * self.granted.estimate(now))
            }
            _ => limit,
        }
    }

    fn ramped(&self, rate: f64, knobs: &AutoKnobs, now: f64) -> f64 {
        let ramp_start = self.reduced + knobs.duration - knobs.ramp_up_time;
        match now >= ramp_start && rate != f64::MAX {
            false => rate,
            true => {
                let busyness = match knobs.target_busyness == 0.0 {
                    true => 0.01,
                    false => knobs.target_busyness,
                };
                let progress = (now - ramp_start) / knobs.ramp_up_time;
                target_rate(busyness, busyness.powf(1.0 - progress), rate)
            }
        }
    }
}

fn target_rate(busyness: f64, target: f64, requested: f64) -> f64 {
    assert!(
        busyness > 0.0 && busyness <= 1.0,
        "a throttled tag causes some of the load"
    );
    match target < 1.0 {
        true => requested * (target * (1.0 - busyness) / ((1.0 - target) * busyness)),
        false => f64::MAX,
    }
}

enum Fate {
    Kept(ClientLimits),
    Forgotten,
    Interrupted(ClientLimits),
}

#[derive(Clone, Debug)]
pub struct Throttles {
    knobs: AutoKnobs,
    automatic: Table<Tag, Throttle>,
    manual: Table<Tag, BTreeMap<Urgency, Throttle>>,
    demand: Table<Tag, Smoother>,
}

impl Throttles {
    pub fn new(knobs: AutoKnobs) -> Self {
        Self {
            knobs,
            automatic: Table::default(),
            manual: Table::default(),
            demand: Table::default(),
        }
    }

    pub fn automatic_count(&self) -> usize {
        self.automatic.len()
    }

    pub fn manual_count(&self) -> usize {
        self.manual.values().map(BTreeMap::len).sum()
    }

    pub fn manual_limit(&self, tag: &Tag, urgency: Urgency) -> Option<TagLimit> {
        self.manual
            .get(tag)
            .and_then(|throttles| throttles.get(&urgency))
            .map(|throttle| throttle.limit)
    }

    pub fn impose_automatically(
        &mut self,
        tag: &Tag,
        limit: TagLimit,
        host: &impl Host,
    ) -> Option<f64> {
        let now = host.now();
        assert!(limit.rate >= 0.0 && limit.expiration > now);
        self.automatic_throttle(tag, now)?;
        self.apply_automatically(tag, limit, host)
    }

    pub fn adapt(&mut self, tag: &Tag, busyness: f64, host: &impl Host) -> Option<f64> {
        let now = host.now();
        let knobs = self.knobs;
        let origin = self.automatic_throttle(tag, now)?;
        let throttle = self.automatic.get_mut(tag).expect("the tag is throttled");
        let is_young = now <= throttle.created + knobs.aggregation_time;
        let is_fresh = now <= throttle.updated + knobs.update_interval;
        let rate = match (origin, is_young, is_fresh) {
            (Origin::New, true, _) => Some(f64::MAX),
            (Origin::Known, true, _) | (_, false, true) => None,
            (_, false, false) => {
                let demand = self
                    .demand
                    .get_or_insert_with(tag, || Smoother::new(knobs.smoothing_window))
                    .rate(now);
                let rate = target_rate(busyness, knobs.target_busyness, demand);
                let relaxes = throttle.is_live(now) && rate >= throttle.limit.rate;
                (!relaxes).then(|| {
                    throttle.updated = now;
                    if rate < throttle.limit.rate {
                        throttle.reduced = now;
                    }
                    rate
                })
            }
        }?;
        let limit = TagLimit {
            rate,
            expiration: now + knobs.duration,
        };
        self.apply_automatically(tag, limit, host)
    }

    pub fn impose_manually(
        &mut self,
        tag: &Tag,
        urgency: Urgency,
        limit: TagLimit,
        previous: Option<TagLimit>,
        host: &impl Host,
    ) {
        let now = host.now();
        let window = self.knobs.smoothing_window;
        assert!(limit.rate >= 0.0 && limit.expiration > now);
        let mut throttle = Throttle {
            limit,
            ..Throttle::new(window, now)
        };
        let announcement = match previous {
            None => Some(c"RatekeeperAddingManualThrottle"),
            Some(previous) if previous != limit => Some(c"RatekeeperUpdatingManualThrottle"),
            Some(_) => None,
        };
        announcement.into_iter().for_each(|kind| {
            host.report(
                Event::info(kind)
                    .detail(c"Tag", tag.text())
                    .detail(c"Rate", limit.rate)
                    .detail(c"Priority", urgency.name().to_owned())
                    .detail(c"SecondsToExpiration", limit.expiration - now),
            );
        });
        let demand = self
            .demand
            .get_or_insert_with(tag, || Smoother::new(window))
            .rate(now);
        throttle
            .client_rate(Some(demand), now)
            .expect("a new throttle has not expired");
        let displaced = self
            .manual
            .get_or_insert_with(tag, BTreeMap::new)
            .insert(urgency, throttle);
        assert!(displaced.is_none(), "each throttle is listed once");
    }

    pub fn add_requests(&mut self, tag: &Tag, requests: i32, now: f64) {
        if requests > 0 {
            let window = self.knobs.smoothing_window;
            let demand = self
                .demand
                .get_or_insert_with(tag, || Smoother::new(window));
            demand.add(requests.into(), now);
            let rate = Some(demand.rate(now));
            let manual = self
                .manual
                .get_mut(tag)
                .into_iter()
                .flat_map(BTreeMap::values_mut);
            self.automatic
                .get_mut(tag)
                .into_iter()
                .chain(manual)
                .for_each(|throttle| {
                    throttle.client_rate(rate, now);
                });
        }
    }

    pub fn client_limits(&mut self, automation: Automation, host: &impl Host) -> Vec<ClientLimits> {
        let tags: Vec<Tag> = self.demand.keys().cloned().collect();
        let mut limits = Vec::with_capacity(tags.len());
        let _ =
            tags.into_iter()
                .try_for_each(|tag| match self.review(tag.clone(), automation, host) {
                    Fate::Kept(kept) => {
                        limits.push(kept);
                        ControlFlow::Continue(())
                    }
                    Fate::Forgotten => {
                        self.demand.remove(&tag);
                        ControlFlow::Continue(())
                    }
                    Fate::Interrupted(kept) => {
                        limits.push(kept);
                        ControlFlow::Break(())
                    }
                });
        limits
    }

    fn review(&mut self, tag: Tag, automation: Automation, host: &impl Host) -> Fate {
        let now = host.now();
        let demand = self.demand.get(&tag).map(|demand| demand.rate(now));
        let manual = self
            .manual
            .get_mut(&tag)
            .map(|throttles| manual_limits(throttles, demand, now));
        match manual {
            Some(limits) if self.manual.get(&tag).is_some_and(BTreeMap::is_empty) => {
                self.manual.remove(&tag);
                Fate::Interrupted(ClientLimits { tag, limits })
            }
            manual => {
                let mut limits = manual.unwrap_or_default();
                let presence = self.review_automatic(&tag, demand, automation, &mut limits, host);
                match (presence, limits.is_empty()) {
                    (Presence::Absent, true) => Fate::Forgotten,
                    _ => Fate::Kept(ClientLimits { tag, limits }),
                }
            }
        }
    }

    fn review_automatic(
        &mut self,
        tag: &Tag,
        demand: Option<f64>,
        automation: Automation,
        limits: &mut BTreeMap<Urgency, TagLimit>,
        host: &impl Host,
    ) -> Presence {
        let now = host.now();
        let knobs = self.knobs;
        let reviewed = self
            .automatic
            .get_mut(tag)
            .map(|throttle| (throttle.client_rate(demand, now), &*throttle));
        match (reviewed, automation) {
            (None, _) => Presence::Absent,
            (Some((None, _)), _) => match host.misbehaves(LINGERING, Odds::Usual) {
                true => Presence::Present,
                false => {
                    self.automatic.remove(tag);
                    Presence::Absent
                }
            },
            (Some((Some(_), _)), Automation::Disabled) => Presence::Present,
            (Some((Some(rate), throttle)), Automation::Enabled) => {
                let expiration = throttle.limit.expiration;
                let limit = TagLimit {
                    rate: throttle.ramped(rate, &knobs, now),
                    expiration,
                };
                limits
                    .entry(Urgency::Default)
                    .and_modify(|manual| {
                        if manual.rate > limit.rate {
                            *manual = limit;
                        }
                    })
                    .or_insert(limit);
                limits.insert(
                    Urgency::Batch,
                    TagLimit {
                        rate: 0.0,
                        expiration,
                    },
                );
                Presence::Present
            }
        }
    }

    fn automatic_throttle(&mut self, tag: &Tag, now: f64) -> Option<Origin> {
        let window = self.knobs.smoothing_window;
        let room = (self.automatic.len() as u64) < self.knobs.most_tags as u64;
        let known = self.automatic.get_mut(tag);
        match known {
            Some(throttle) if throttle.is_live(now) => Some(Origin::Known),
            Some(throttle) => {
                *throttle = Throttle::new(window, now);
                Some(Origin::New)
            }
            None => room.then(|| {
                self.automatic
                    .get_or_insert_with(tag, || Throttle::new(window, now));
                self.demand
                    .get_or_insert_with(tag, || Smoother::new(window));
                Origin::New
            }),
        }
    }

    fn apply_automatically(&mut self, tag: &Tag, limit: TagLimit, host: &impl Host) -> Option<f64> {
        let now = host.now();
        let demand = self.demand.get(tag).map(|demand| demand.rate(now));
        let throttle = self.automatic.get_mut(tag).expect("the tag is throttled");
        throttle.limit = limit;
        let client_rate = throttle.client_rate(demand, now);
        host.report(
            Event::info(c"RkSetAutoThrottle")
                .detail(c"Tag", tag.text())
                .detail(c"TargetRate", limit.rate)
                .detail(c"Expiration", limit.expiration - now)
                .detail(c"ClientRate", client_rate)
                .detail(c"Created", now - throttle.created)
                .detail(c"LastUpdate", now - throttle.updated)
                .detail(c"LastReduced", now - throttle.reduced),
        );
        (limit.rate != f64::MAX).then_some(limit.rate)
    }
}

#[derive(Clone, Copy, Debug)]
enum Origin {
    New,
    Known,
}

enum Presence {
    Absent,
    Present,
}

fn manual_limits(
    throttles: &mut BTreeMap<Urgency, Throttle>,
    demand: Option<f64>,
    now: f64,
) -> BTreeMap<Urgency, TagLimit> {
    Urgency::ALL
        .into_iter()
        .rev()
        .scan(None, |strictest: &mut Option<TagLimit>, urgency| {
            let limit = throttles.get_mut(&urgency).map(|throttle| {
                let expiration = throttle.limit.expiration;
                throttle
                    .client_rate(demand, now)
                    .map(|rate| TagLimit { rate, expiration })
            });
            match limit {
                Some(None) => {
                    throttles.remove(&urgency);
                }
                Some(Some(limit))
                    if strictest.is_none_or(|strictest| strictest.rate > limit.rate) =>
                {
                    *strictest = Some(limit);
                }
                Some(Some(_)) | None => {}
            }
            Some(strictest.map(|limit| (urgency, limit)))
        })
        .flatten()
        .collect()
}
