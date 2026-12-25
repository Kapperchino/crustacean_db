use crustacean_runtime::host::{Host, Setting};

use crate::{
    DB_END,
    delta::{Encoding, Neighbour, Overhead},
    node::{self, Kind},
    pager::{Domain, Domains, Keyring, Pager},
    record::Record,
    tree::{self, Bounds, EXTRA_LARGE_NODE_BYTES, Width},
};

const FEWEST_BRANCH_RECORDS: usize = 4;

#[derive(Clone, Copy, Debug)]
pub struct Slack {
    pub largest: f64,
    pub spread: f64,
}

#[derive(Clone, Copy, Debug)]
pub struct Zone {
    pub domain: Domain,
    pub prefix: usize,
    fallback: Fallback,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fallback {
    Allowed,
    Ruled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Zoning {
    Unzoned,
    Uniform,
    Mixed,
}

impl Zoning {
    fn of(keys: &impl Keyring, records: &[Record<'_>]) -> Self {
        let domain_of = |record: &Record<'_>| keys.territory(record.key).domain;
        match (keys.domains(), records) {
            (Domains::Shared, _) => Self::Unzoned,
            (Domains::Separate, [first, .., last]) => {
                let (first, last) = (domain_of(first), domain_of(last));
                match first == last && first != keys.default_domain() {
                    true => Self::Uniform,
                    false => Self::Mixed,
                }
            }
            (Domains::Separate, _) => Self::Uniform,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Plan {
    pub start: usize,
    pub count: usize,
    pub blocks: usize,
    pub capacity: usize,
    pub record_bytes: usize,
    pub zone: Option<Zone>,
    left: i64,
    width: Width,
}

impl Plan {
    pub fn end(&self) -> usize {
        self.start + self.count
    }

    pub fn domain(&self) -> Option<Domain> {
        self.zone.map(|zone| zone.domain)
    }

    pub fn used_fraction(&self) -> f64 {
        (self.capacity as i64 - self.left) as f64 / self.capacity as f64
    }

    pub fn stored_fraction(&self) -> f64 {
        self.record_bytes as f64 / self.capacity as f64
    }

    fn slack(&self) -> f64 {
        self.left as f64 / self.capacity as f64
    }

    pub fn without_first(&self, record: Record<'_>) -> Self {
        Self {
            start: self.start + 1,
            count: self.count - 1,
            record_bytes: self.record_bytes - record.key.len(),
            ..self.clone()
        }
    }

    fn give_last(&mut self, next: &mut Self, record: Record<'_>, delta: usize) {
        self.count -= 1;
        self.left += (delta + self.width.node_header()) as i64;
        self.record_bytes -= record.bytes();
        next.start -= 1;
        next.count += 1;
        next.left -= (delta + next.width.node_header()) as i64;
        next.record_bytes += record.bytes();
    }

    fn can_take(&self, delta: usize) -> bool {
        self.left >= (delta + self.width.node_header()) as i64
    }

    fn expanded(mut self, block: usize) -> Self {
        while self.left < 0 {
            let blocks = self.left.unsigned_abs().div_ceil(block as u64) as usize;
            self.blocks += blocks;
            self.capacity += blocks * block;
            self.left += (blocks * block) as i64;
            if (self.width, Width::of_space(self.capacity)) == (Width::Small, Width::Large) {
                self.width = Width::Large;
                self.left -= (self.count * EXTRA_LARGE_NODE_BYTES) as i64;
            }
        }
        self
    }
}

pub struct Splitter<'a, P> {
    pager: &'a P,
    slack: Slack,
    kind: Kind,
    records: &'a [Record<'a>],
    upper: &'a [u8],
    deltas: Vec<usize>,
    zoning: Zoning,
}

impl<'a, P: Pager> Splitter<'a, P> {
    pub fn new(
        pager: &'a P,
        slack: Slack,
        kind: Kind,
        records: &'a [Record<'a>],
        bounds: Bounds<'a>,
    ) -> Self {
        let shared = bounds.lower.shared_prefix(bounds.upper, 0);
        let previous = std::iter::once(&bounds.lower).chain(records);
        let deltas = records
            .iter()
            .zip(previous)
            .map(|(record, previous)| {
                let prefix = record.shared_prefix(*previous, shared);
                Encoding::new(*record, Neighbour::Previous, prefix).size(Overhead::Worst)
            })
            .collect();
        Self {
            pager,
            slack,
            kind,
            records,
            upper: bounds.upper.key,
            deltas,
            zoning: Zoning::of(pager, records),
        }
    }

    pub fn plans(&self, host: &impl Host) -> Vec<Plan> {
        let mut plans = self.filled();
        if plans.len() > 1 && !(host.setting() == Setting::Simulated && host.uniform() < 0.5) {
            self.balance(&mut plans);
        }
        plans
    }

    fn filled(&self) -> Vec<Plan> {
        let (mut finished, last) = (0..self.records.len()).fold(
            (Vec::new(), self.empty_plan(0)),
            |(mut finished, plan), index| {
                let extended = self.extended(&plan, index).unwrap_or_else(|| {
                    let next = self.empty_plan(plan.end());
                    finished.push(self.finished(plan));
                    self.extended(&next, index)
                        .expect("an empty page takes any record")
                });
                (finished, extended)
            },
        );
        finished.push(self.finished(last));
        finished
    }

    fn balance(&self, plans: &mut [Plan]) {
        if let [.., donor, last] = plans
            && donor.domain() == last.domain()
        {
            while last.slack() > self.slack.spread
                && donor.count > self.fewest_records()
                && last.can_take(self.deltas[donor.end() - 1])
            {
                let moved = donor.end() - 1;
                donor.give_last(last, self.records[moved], self.deltas[moved]);
            }
        }
    }

    fn fewest_records(&self) -> usize {
        match self.kind {
            Kind::Leaf => 1,
            Kind::Branch => FEWEST_BRANCH_RECORDS,
        }
    }

    fn empty_plan(&self, start: usize) -> Plan {
        let capacity = self.pager.block_size();
        let overhead = node::HEADER_SIZE + tree::HEADER_SIZE;
        Plan {
            start,
            count: 0,
            blocks: 1,
            capacity,
            record_bytes: 0,
            zone: None,
            left: self.pager.usable_size() as i64 - overhead as i64,
            width: Width::of_space(capacity),
        }
    }

    fn finished(&self, plan: Plan) -> Plan {
        let zone = plan.zone.map(|zone| Zone {
            domain: match zone.fallback {
                Fallback::Allowed => self.pager.default_domain(),
                Fallback::Ruled => zone.domain,
            },
            ..zone
        });
        Plan { zone, ..plan }
    }

    fn extended(&self, plan: &Plan, index: usize) -> Option<Plan> {
        let (record, delta) = (self.records[index], self.deltas[index]);
        let must_grow = plan.count < self.fewest_records() || plan.slack() > self.slack.largest;
        let zone = (must_grow || plan.can_take(delta))
            .then(|| self.extended_zone(plan.zone, index))
            .flatten()?;
        let grown = Plan {
            count: plan.count + 1,
            left: plan.left - (delta + plan.width.node_header()) as i64,
            record_bytes: plan.record_bytes + record.bytes(),
            zone: zone.known(),
            ..plan.clone()
        };
        Some(grown.expanded(self.pager.block_size()))
    }

    fn extended_zone(&self, zone: Option<Zone>, index: usize) -> Option<Extension> {
        let key = self.records[index].key;
        match (self.zoning, zone) {
            (Zoning::Unzoned, _) => Some(Extension::Unzoned),
            (Zoning::Uniform | Zoning::Mixed, None) => {
                let territory = self.pager.territory(key);
                let fallback = match (self.kind, self.stands_alone(index)) {
                    (Kind::Branch, true) => Fallback::Allowed,
                    _ => Fallback::Ruled,
                };
                Some(Extension::Within(Zone {
                    domain: territory.domain,
                    prefix: territory.prefix,
                    fallback,
                }))
            }
            (Zoning::Uniform, Some(zone)) => {
                assert!(zone.prefix < key.len(), "one page holds two whole prefixes");
                Some(Extension::Within(zone.without_fallback()))
            }
            (Zoning::Mixed, Some(zone)) => self.mixed_zone(zone, index).map(Extension::Within),
        }
    }

    fn mixed_zone(&self, zone: Zone, index: usize) -> Option<Zone> {
        let territory = self.pager.territory(self.records[index].key);
        let default = self.pager.default_domain();
        match (
            territory.domain == zone.domain,
            zone.domain == default,
            zone.fallback,
        ) {
            (true, true, _) => Some(zone),
            (true, false, _) => Some(zone.without_fallback()),
            (false, _, Fallback::Allowed) if self.stands_alone(index) => Some(Zone {
                domain: default,
                prefix: 0,
                fallback: Fallback::Allowed,
            }),
            (false, _, _) => None,
        }
    }

    fn stands_alone(&self, index: usize) -> bool {
        let key = self.records[index].key;
        let next = self
            .records
            .get(index + 1)
            .map_or(self.upper, |record| record.key);
        let territory = self.pager.territory(key);
        let is_last_of_prefix =
            territory.prefix == key.len() && (next == DB_END || !next.starts_with(key));
        territory.domain == self.pager.default_domain() || is_last_of_prefix
    }
}

enum Extension {
    Unzoned,
    Within(Zone),
}

impl Extension {
    fn known(self) -> Option<Zone> {
        match self {
            Self::Unzoned => None,
            Self::Within(zone) => Some(zone),
        }
    }
}

impl Zone {
    fn without_fallback(self) -> Self {
        Self {
            fallback: Fallback::Ruled,
            ..self
        }
    }
}
