use std::collections::{BTreeMap, HashMap, HashSet};

use bytes::Bytes;
use crustacean_runtime::{
    event::{Event, Repetition, Reporter},
    host::Host,
};

use crate::{
    gate::Quota,
    ledger::TagQuota,
    limit::{ClientLimits, TagLimit, Urgency},
    smoother::{Smoother, Trend, greater, lesser},
    table::Table,
    tag::Tag,
    throttler::StorageLoad,
    uid::Uid,
};

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct QuotaKnobs {
    pub cost_folding_time: f64,
    pub count_folding_time: f64,
    pub rate_folding_time: f64,
    pub target_folding_time: f64,
    pub least_rate: f64,
    pub trace_interval: f64,
    pub expire_after: i64,
    pub most_tags: i64,
    pub page_size: i64,
}

#[derive(Clone, Debug)]
struct Costs {
    read: Smoother,
    write: Smoother,
}

impl Costs {
    fn new(folding_time: f64) -> Self {
        Self {
            read: Smoother::new(folding_time),
            write: Smoother::new(folding_time),
        }
    }

    fn total(&self, now: f64) -> f64 {
        self.read.forecast(now) + self.write.forecast(now)
    }
}

#[derive(Clone, Debug)]
struct Statistics {
    quota: Option<TagQuota>,
    transactions: Trend,
    client_rate: Smoother,
    target_rate: Smoother,
    last_transaction: f64,
    last_report: f64,
}

impl Statistics {
    fn new(knobs: &QuotaKnobs, now: f64) -> Self {
        Self {
            quota: None,
            transactions: Trend::new(knobs.count_folding_time, knobs.rate_folding_time),
            client_rate: Smoother::new(knobs.target_folding_time),
            target_rate: Smoother::new(knobs.target_folding_time),
            last_transaction: now,
            last_report: 0.0,
        }
    }

    fn total_quota(&self) -> f64 {
        self.quota.map_or(0.0, |quota| quota.total as f64)
    }

    fn client_limit(&mut self, target: f64, least: f64, now: f64) -> f64 {
        let share = (target / self.transactions.rate(now)) * self.client_rate.estimate(now);
        self.client_rate
            .set_total(greater(least, lesser(target, share)), now);
        greater(self.client_rate.estimate(now), least)
    }

    fn smoothed_target(&mut self, target: f64, now: f64) -> f64 {
        self.target_rate.set_total(target, now);
        self.target_rate.estimate(now)
    }
}

#[derive(Clone, Debug)]
struct Health {
    zone: Option<Bytes>,
    sustainable: Option<f64>,
}

#[derive(Clone, Copy)]
enum Operation {
    Read,
    Write,
}

struct ServerView<'a> {
    zone: &'a Option<Bytes>,
    costs: &'a Table<Tag, Costs>,
    limiting_cost: f64,
    quotas: f64,
}

#[derive(Clone, Copy, Debug)]
struct Target {
    rate: f64,
    average_cost: f64,
    limiting: Option<f64>,
    reserved: f64,
    desired: f64,
    quota: TagQuota,
}

impl Target {
    fn is_busy(&self) -> bool {
        self.limiting
            .is_some_and(|limiting| limiting < self.desired)
    }
}

struct Plan {
    tag: Tag,
    target: Target,
    event: Option<Event>,
}

pub struct Quotas<H> {
    host: H,
    knobs: QuotaKnobs,
    spared_zones: usize,
    revision: u64,
    busy_tags: u32,
    health: BTreeMap<Uid, Health>,
    tags: Table<Tag, Statistics>,
    costs: Table<Uid, Table<Tag, Costs>>,
}

impl<H: Host> Quotas<H> {
    pub fn new(host: H, knobs: QuotaKnobs, spared_zones: usize) -> Self {
        Self {
            host,
            knobs,
            spared_zones,
            revision: 0,
            busy_tags: 0,
            health: BTreeMap::new(),
            tags: Table::default(),
            costs: Table::default(),
        }
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn busy_tags(&self) -> u32 {
        self.busy_tags
    }

    pub fn tracked(&self) -> usize {
        self.tags.len()
    }

    pub fn limited(&self) -> usize {
        self.tags
            .values()
            .filter(|statistics| statistics.quota.is_some())
            .count()
    }

    pub fn set_quota(&mut self, tag: &Tag, quota: Option<TagQuota>) {
        self.statistics(tag).quota = quota;
    }

    pub fn adopt(&mut self, quotas: &[(Tag, TagQuota)]) {
        quotas
            .iter()
            .for_each(|(tag, quota)| self.set_quota(tag, Some(*quota)));
        let limited: HashSet<&Tag> = quotas.iter().map(|(tag, _)| tag).collect();
        self.tags
            .entries_mut()
            .filter(|(tag, _)| !limited.contains(tag))
            .for_each(|(_, statistics)| statistics.quota = None);
        self.forget_idle_tags();
        self.revision += 1;
    }

    pub fn forget_idle_tags(&mut self) {
        let now = self.host.now();
        let expire_after = self.knobs.expire_after as f64;
        let idle: Vec<Tag> = self
            .tags
            .iter()
            .filter(|(_, statistics)| now - statistics.last_transaction >= expire_after)
            .map(|(tag, _)| tag.clone())
            .collect();
        idle.iter().for_each(|tag| {
            self.tags.remove(tag);
            self.costs.entries_mut().for_each(|(_, costs)| {
                costs.remove(tag);
            });
        });
    }

    pub fn add_requests(&mut self, tag: &Tag, count: i32) {
        let now = self.host.now();
        let is_full = self.tags.len() as u64 == self.knobs.most_tags as u64;
        match is_full && !self.tags.contains(tag) {
            true => self.host.report(
                Event::info(c"GlobalTagThrottler_IgnoringRequests")
                    .by(Reporter::Nobody)
                    .repeated(Repetition::OncePerMinute)
                    .detail(c"Tag", tag.text())
                    .detail(c"Count", i64::from(count)),
            ),
            false => {
                let statistics = self.statistics(tag);
                statistics.last_transaction = now;
                statistics.transactions.add(count.into(), now);
            }
        }
    }

    pub fn observe(&mut self, load: &StorageLoad<'_>) {
        let now = self.host.now();
        let folding_time = self.knobs.cost_folding_time;
        self.health.insert(
            load.id,
            Health {
                zone: load.zone.cloned(),
                sustainable: load.sustainable,
            },
        );
        let costs = self.costs.get_or_insert_with(&load.id, Table::default);
        [
            (Operation::Read, load.reads),
            (Operation::Write, load.writes),
        ]
        .into_iter()
        .flat_map(|(operation, busy)| busy.iter().map(move |busy| (operation, busy)))
        .filter(|(_, busy)| self.tags.contains(&busy.tag))
        .for_each(|(operation, busy)| {
            let costs = costs.get_or_insert_with(&busy.tag, || Costs::new(folding_time));
            match operation {
                Operation::Read => costs.read.set_total(busy.rate, now),
                Operation::Write => costs.write.set_total(busy.rate, now),
            }
        });
        let [reads, writes] = [load.reads, load.writes]
            .map(|busy| busy.iter().map(|busy| &busy.tag).collect::<HashSet<&Tag>>());
        costs.entries_mut().for_each(|(tag, costs)| {
            if !reads.contains(tag) {
                costs.read.set_total(0.0, now);
            }
            if !writes.contains(tag) {
                costs.write.set_total(0.0, now);
            }
        });
    }

    pub fn proxy_rates(&mut self, proxies: i32) -> Vec<Quota> {
        let now = self.host.now();
        self.plans(c"GlobalTagThrottler_GotRate")
            .into_iter()
            .map(|Plan { tag, target, event }| {
                let statistics = self.statistics(&tag);
                let smoothed = statistics.smoothed_target(target.rate, now);
                self.announce(
                    &tag,
                    event.map(|event| {
                        event
                            .detail(c"SmoothedTargetTps", smoothed)
                            .detail(c"NumProxies", i64::from(proxies))
                    }),
                );
                Quota {
                    tag,
                    rate: greater(1.0, smoothed / f64::from(proxies)),
                }
            })
            .collect()
    }

    pub fn client_limits(&mut self) -> Vec<ClientLimits> {
        let now = self.host.now();
        let least = self.knobs.least_rate;
        self.plans(c"GlobalTagThrottler_GotClientRate")
            .into_iter()
            .map(|Plan { tag, target, event }| {
                let rate = self.statistics(&tag).client_limit(target.rate, least, now);
                self.announce(&tag, event.map(|event| event.detail(c"ClientTps", rate)));
                let limit = TagLimit {
                    rate,
                    expiration: f64::MAX,
                };
                ClientLimits {
                    tag,
                    limits: [Urgency::Batch, Urgency::Default]
                        .map(|urgency| (urgency, limit))
                        .into(),
                }
            })
            .collect()
    }

    fn statistics(&mut self, tag: &Tag) -> &mut Statistics {
        let (now, knobs) = (self.host.now(), &self.knobs);
        self.tags
            .get_or_insert_with(tag, || Statistics::new(knobs, now))
    }

    fn announce(&mut self, tag: &Tag, event: Option<Event>) {
        if let Some(event) = event {
            self.host.report(event);
            self.statistics(tag).last_report = self.host.now();
        }
    }

    fn plans(&mut self, kind: &'static std::ffi::CStr) -> Vec<Plan> {
        let now = self.host.now();
        let servers = self.servers(now);
        let plans: Vec<Plan> = self
            .tags
            .iter()
            .filter_map(|(tag, statistics)| {
                let transaction_rate = statistics.transactions.rate(now);
                let cost = self
                    .costs
                    .values()
                    .filter_map(|costs| costs.get(tag))
                    .fold(0.0, |total, costs| total + costs.total(now));
                let target = self.target(tag, statistics, transaction_rate, cost, &servers)?;
                let is_due = now - statistics.last_report > self.knobs.trace_interval;
                let event = is_due.then(|| {
                    Event::info(kind)
                        .detail(c"TransactionRate", transaction_rate)
                        .detail(c"Cost", cost)
                        .detail(c"Tag", tag.text())
                        .detail(c"TargetTps", target.rate)
                        .detail(c"AverageTransactionCost", target.average_cost)
                        .detail(c"LimitingTps", target.limiting)
                        .detail(c"ReservedTps", target.reserved)
                        .detail(c"DesiredTps", target.desired)
                        .detail(c"NumStorageServers", self.costs.len())
                        .detail(c"TotalQuota", target.quota.total as f64)
                        .detail(c"ReservedQuota", target.quota.reserved as f64)
                });
                let tag = tag.clone();
                Some(Plan { tag, target, event })
            })
            .collect();
        self.busy_tags = plans.iter().filter(|plan| plan.target.is_busy()).count() as u32;
        plans
    }

    fn servers(&self, now: f64) -> Vec<ServerView<'_>> {
        self.health
            .iter()
            .filter_map(|(id, health)| {
                let costs = self.costs.get(id)?;
                let cost = costs
                    .values()
                    .fold(0.0, |total, costs| total + costs.total(now));
                let quotas = costs
                    .keys()
                    .map(|tag| self.tags.get(tag).map_or(0.0, Statistics::total_quota))
                    .fold(0.0, |total, quota| total + quota);
                Some(ServerView {
                    zone: &health.zone,
                    costs,
                    limiting_cost: health.sustainable? * cost,
                    quotas,
                })
            })
            .collect()
    }

    fn average_cost(&self, cost: f64, transaction_rate: f64) -> Option<f64> {
        (transaction_rate >= self.knobs.least_rate)
            .then(|| greater(self.knobs.page_size as f64, cost / transaction_rate))
    }

    fn target(
        &self,
        tag: &Tag,
        statistics: &Statistics,
        transaction_rate: f64,
        cost: f64,
        servers: &[ServerView<'_>],
    ) -> Option<Target> {
        let average_cost = self.average_cost(cost, transaction_rate)?;
        let quota = statistics.quota?;
        let now = self.host.now();
        let limits = servers.iter().filter_map(|server| {
            let cost = server.costs.get(tag)?.total(now);
            let average_cost = self.average_cost(cost, transaction_rate)?;
            let share = match quota.total {
                0 => 0.0,
                total => total as f64 / server.quotas,
            };
            Some((server.zone, server.limiting_cost * share / average_cost))
        });
        let limiting = self.spare_worst_zones(limits);
        let desired = quota.total as f64 / average_cost;
        let reserved = quota.reserved as f64 / average_cost;
        let attainable = limiting.map_or(desired, |limiting| lesser(desired, limiting));
        Some(Target {
            rate: greater(reserved, attainable),
            average_cost,
            limiting,
            reserved,
            desired,
            quota,
        })
    }

    fn spare_worst_zones<'a>(
        &self,
        limits: impl Iterator<Item = (&'a Option<Bytes>, f64)>,
    ) -> Option<f64> {
        let zones = limits.fold(HashMap::new(), |mut zones, (zone, limit)| {
            zones
                .entry(zone)
                .and_modify(|worst| *worst = lesser(*worst, limit))
                .or_insert(limit);
            zones
        });
        let mut worst: Vec<f64> = zones.into_values().collect();
        (worst.len() > self.spared_zones).then(|| {
            *worst
                .select_nth_unstable_by(self.spared_zones, f64::total_cmp)
                .1
        })
    }
}
