use std::{
    cmp::Ordering,
    collections::{BTreeSet, HashSet},
};

use bytes::Bytes;
use crustacean_runtime::{event::Severity, host::Host};

use super::{role::Novelty, routes::Routes};
use crate::{trace::unsigned, uid::Uid};

type Tree = Option<Box<Node>>;

#[derive(Clone, Debug)]
struct Node {
    key: Bytes,
    weight: i64,
    total: i64,
    height: i32,
    lower: Tree,
    upper: Tree,
}

impl Node {
    fn leaf(key: Bytes, weight: i64) -> Self {
        Self {
            key,
            weight,
            total: weight,
            height: 1,
            lower: None,
            upper: None,
        }
    }

    fn total(tree: &Tree) -> i64 {
        tree.as_ref().map_or(0, |node| node.total)
    }

    fn height(tree: &Tree) -> i32 {
        tree.as_ref().map_or(0, |node| node.height)
    }

    fn lean(&self) -> i32 {
        Self::height(&self.upper) - Self::height(&self.lower)
    }

    fn joined(mut self, lower: Tree, upper: Tree) -> Box<Self> {
        self.total = self.weight + Self::total(&lower) + Self::total(&upper);
        self.height = 1 + Self::height(&lower).max(Self::height(&upper));
        (self.lower, self.upper) = (lower, upper);
        Box::new(self)
    }

    fn turned_up(mut self) -> Box<Self> {
        let mut root = self.lower.take().expect("the lower side is taller");
        let (outer, inner) = (root.lower.take(), root.upper.take());
        let upper = self.upper.take();
        let node = self.joined(inner, upper);
        root.joined(outer, Some(node))
    }

    fn turned_down(mut self) -> Box<Self> {
        let mut root = self.upper.take().expect("the upper side is taller");
        let (inner, outer) = (root.lower.take(), root.upper.take());
        let lower = self.lower.take();
        let node = self.joined(lower, inner);
        root.joined(Some(node), outer)
    }

    fn balanced(mut self) -> Box<Self> {
        match self.lean() {
            2 => {
                self.upper = self.upper.map(|node| match node.lean() {
                    -1 => node.turned_up(),
                    _ => node,
                });
                self.turned_down()
            }
            -2 => {
                self.lower = self.lower.map(|node| match node.lean() {
                    1 => node.turned_down(),
                    _ => node,
                });
                self.turned_up()
            }
            _ => Box::new(self),
        }
    }

    fn with(tree: Tree, key: Bytes, weight: i64) -> Box<Self> {
        match tree {
            None => Box::new(Self::leaf(key, weight)),
            Some(mut node) => {
                let (mut lower, mut upper) = (node.lower.take(), node.upper.take());
                match key.cmp(&node.key) {
                    Ordering::Less => lower = Some(Self::with(lower, key, weight)),
                    Ordering::Greater => upper = Some(Self::with(upper, key, weight)),
                    Ordering::Equal => node.weight += weight,
                }
                node.joined(lower, upper).balanced()
            }
        }
    }

    fn at(&self, sought: f64) -> Option<&Bytes> {
        match &self.lower {
            Some(lower) if sought < lower.total as f64 => lower.at(sought),
            _ => {
                let beyond = sought - self.total as f64;
                match &self.upper {
                    None => (beyond < 0.0).then_some(&self.key),
                    Some(upper) => {
                        let beyond = beyond + upper.total as f64;
                        match beyond < 0.0 {
                            true => Some(&self.key),
                            false => upper.at(beyond),
                        }
                    }
                }
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct Sample {
    pub key: Bytes,
    pub bytes: i64,
}

#[derive(Debug, Default)]
pub struct Samples {
    tree: Tree,
    bytes: f64,
    messages: HashSet<Uid>,
}

impl Samples {
    pub fn record(&mut self, message: Uid, samples: impl IntoIterator<Item = Sample>) -> Novelty {
        match self.messages.insert(message) {
            false => Novelty::Repeated,
            true => {
                samples.into_iter().for_each(|sample| {
                    self.tree = Some(Node::with(self.tree.take(), sample.key, sample.bytes));
                    self.bytes += sample.bytes as f64;
                });
                Novelty::New
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.tree.is_none()
    }

    pub fn at(&self, sought: f64) -> Option<&Bytes> {
        self.tree
            .as_ref()
            .filter(|_| sought < self.bytes)
            .and_then(|root| root.at(sought))
    }

    fn describe_excess(&self, host: &impl Host, slots: usize, appliers: usize) {
        let report = |severity, kind_of_excess: Excess| {
            let event = unsigned(
                severity,
                c"FastRestoreControllerPhaseCalculateApplierKeyRanges",
            );
            host.report(match kind_of_excess {
                Excess::Appliers => event
                    .detail(c"NotAllAppliersAreUsed", slots)
                    .detail(c"NumAppliers", appliers),
                Excess::Slots => event
                    .detail(c"TooManySlotsThanAppliers", slots)
                    .detail(c"NumAppliers", appliers)
                    .detail(c"SamplingSize", self.bytes)
                    .detail(
                        c"PerformanceMayDegrade",
                        "Last applier handles more data than others",
                    ),
            });
        };
        match slots.cmp(&appliers) {
            Ordering::Less => report(Severity::Alarm, Excess::Appliers),
            Ordering::Equal => {}
            Ordering::Greater if slots == appliers + 1 => report(Severity::Warning, Excess::Slots),
            Ordering::Greater => report(Severity::Error, Excess::Slots),
        }
    }

    pub fn divide(&self, host: &impl Host, batch: i32, appliers: &BTreeSet<Uid>) -> Routes {
        let batch = i64::from(batch);
        let slot_bytes = (self.bytes / appliers.len() as f64).max(1.0);
        let summary = |kind| {
            host.report(
                unsigned(Severity::Info, kind)
                    .detail(c"BatchIndex", batch)
                    .detail(c"SamplingSize", self.bytes)
                    .detail(c"SlotSize", slot_bytes),
            );
        };
        let describe_slot = |slot: i64, cumulative: f64, bound: &Bytes| {
            host.report(
                unsigned(
                    Severity::Info,
                    c"FastRestoreControllerPhaseCalculateApplierKeyRanges",
                )
                .detail(c"BatchIndex", batch)
                .detail(c"CumulativeSize", cumulative)
                .detail(c"Slot", slot)
                .detail(c"LowerBoundKey", bound),
            );
        };
        summary(c"FastRestoreControllerPhaseCalculateApplierKeyRangesStart");
        let steps = std::iter::successors(Some(slot_bytes), |reached| Some(reached + slot_bytes));
        let splits = steps.map_while(|reached| self.at(reached).map(|key| (reached, key.clone())));
        let bounds: BTreeSet<Bytes> = [(slot_bytes, Bytes::new())]
            .into_iter()
            .chain(splits)
            .zip(0..)
            .map(|((reached, bound), slot)| {
                describe_slot(slot, reached, &bound);
                bound
            })
            .collect();
        self.describe_excess(host, bounds.len(), appliers.len());
        let routes: Routes = bounds.into_iter().zip(appliers.iter().copied()).collect();
        routes.describe(host, batch);
        summary(c"FastRestoreControllerPhaseCalculateApplierKeyRangesDone");
        routes
    }
}

enum Excess {
    Appliers,
    Slots,
}
