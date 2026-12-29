use std::cmp::Ordering;

use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    tiling::{Tile, Tiling},
};
use crustacean_runtime::fault::Fault;

use crate::{
    evaluation::{ALL_KEYS_END, Stamp},
    territory::USER_KEYS_END,
    workforce::WorkerId,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Claim {
    pub worker: WorkerId,
    pub stamp: Stamp,
    pub affinity: WorkerId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Holding {
    pub range: KeyRange,
    pub worker: WorkerId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settlement {
    pub range: KeyRange,
    pub claim: Claim,
}

impl From<Tile<'_, Claim>> for Settlement {
    fn from(tile: Tile<'_, Claim>) -> Self {
        Self {
            range: tile.range,
            claim: *tile.value,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Relation {
    Newer,
    Corrected,
    Superseded,
    Agreeing,
}

struct Report {
    range: KeyRange,
    claim: Claim,
}

impl Report {
    fn relation(&self, known: &Settlement) -> Relation {
        let same_range = known.range == self.range;
        let same_worker = known.claim.worker == self.claim.worker;
        let authoritative = self.claim.stamp.epoch == i64::MAX;
        match (known.claim.stamp.cmp(&self.claim.stamp), authoritative) {
            (Ordering::Greater, _) => Relation::Newer,
            (_, true) if !same_worker || !same_range => Relation::Corrected,
            (Ordering::Less, _) if !same_worker && known.claim.worker != WorkerId::NOBODY => {
                Relation::Superseded
            }
            _ => Relation::Agreeing,
        }
    }

    fn is_unique_among(&self, known: &[Settlement]) -> bool {
        self.claim.worker == WorkerId::NOBODY
            || self.claim.stamp.epoch == i64::MAX
            || known
                .iter()
                .all(|known| known.claim.stamp != self.claim.stamp)
    }
}

pub struct Reconciliation {
    claims: Tiling<Claim>,
    outdated: Vec<Holding>,
}

impl Default for Reconciliation {
    fn default() -> Self {
        Self {
            claims: Tiling::new(Claim::default(), ALL_KEYS_END),
            outdated: Vec::new(),
        }
    }
}

impl Reconciliation {
    pub fn report(
        &mut self,
        range: KeyRange,
        worker: WorkerId,
        stamp: Stamp,
    ) -> Result<(), ErrorCode> {
        let report = Report {
            range,
            claim: Claim {
                worker,
                stamp,
                affinity: worker,
            },
        };
        let known: Vec<Settlement> = self
            .claims
            .touching(&report.range)
            .map(Settlement::from)
            .collect();
        let unique = report.is_unique_among(&known);
        let (newer, older): (Vec<Settlement>, Vec<Settlement>) = known
            .into_iter()
            .partition(|known| report.relation(known) == Relation::Newer);
        older.iter().for_each(|known| self.outdate(&report, known));
        if !newer.is_empty() && worker != WorkerId::NOBODY {
            self.outdated.push(Holding {
                range: report.range.clone(),
                worker,
            });
        }
        if !older.is_empty() {
            self.supersede(&report, &newer, &older);
        }
        unique
            .then_some(())
            .ok_or_else(|| Fault::violated("no two workers hold a range with one stamp").code)
    }

    fn outdate(&mut self, report: &Report, known: &Settlement) {
        let disputed = matches!(
            report.relation(known),
            Relation::Corrected | Relation::Superseded
        );
        let holding = Holding {
            range: known.range.clone(),
            worker: known.claim.worker,
        };
        if disputed && known.range != report.range {
            let claim = Claim {
                worker: WorkerId::NOBODY,
                ..known.claim
            };
            self.claims.lay(&known.range, claim);
        }
        if disputed && holding.worker != WorkerId::NOBODY && self.outdated.last() != Some(&holding)
        {
            self.outdated.push(holding);
        }
    }

    fn supersede(&mut self, report: &Report, newer: &[Settlement], older: &[Settlement]) {
        let conflicting = newer.iter().any(|known| known.range != report.range)
            || older
                .iter()
                .any(|known| report.relation(known) == Relation::Corrected);
        let worker = match conflicting {
            true => WorkerId::NOBODY,
            false => report.claim.worker,
        };
        let claim = Claim {
            worker,
            ..report.claim
        };
        self.claims.lay(&report.range, claim);
        newer
            .iter()
            .for_each(|known| self.claims.lay(&known.range, known.claim));
    }

    pub fn outdated(&self) -> &[Holding] {
        &self.outdated
    }

    pub fn settlements(&self) -> Vec<Settlement> {
        self.claims
            .touching(&KeyRange::until_key(USER_KEYS_END))
            .filter(|tile| tile.value.stamp != Stamp::default())
            .map(Settlement::from)
            .collect()
    }
}
