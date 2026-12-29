use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    range_map::RangeMap,
    tiling::{Tile, Tiling},
    version::Version,
};
use crustacean_runtime::fault::Fault;

use crate::{
    evaluation::{
        ALL_KEYS_END, Activity, Candidacy, Evaluation, Evaluations, Judgement, Purpose, Rank,
        Stamp, Verdict,
    },
    merging::{Candidate, Identity, Mergers},
    territory::{Change, Listing, Standing, Territory},
    workforce::{WorkerId, Workforce},
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Fate {
    #[default]
    Kept,
    Purged,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Assignment {
    Normal,
    Continue,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Dispatch {
    Outdated,
    Withheld,
    Replacing,
    Alongside,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Order {
    pub seqno: i64,
    pub dispatch: Dispatch,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Recall {
    pub seqno: i64,
    pub owners: Vec<WorkerId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Report {
    pub range: KeyRange,
    pub current: Stamp,
    pub assigned: Stamp,
    pub request: Request,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Request {
    Split { blocked: Version },
    Merge(Identity),
}

pub struct Manager {
    owners: Tiling<WorkerId>,
    purging: RangeMap<Fate, ()>,
    next_seqno: i64,
    evaluations: Evaluations,
    pub mergers: Mergers,
    pub territory: Territory,
    pub workforce: Workforce,
}

impl Default for Manager {
    fn default() -> Self {
        Self {
            owners: Tiling::new(WorkerId::NOBODY, ALL_KEYS_END),
            purging: RangeMap::default(),
            next_seqno: 1,
            evaluations: Evaluations::default(),
            mergers: Mergers::default(),
            territory: Territory::default(),
            workforce: Workforce::default(),
        }
    }
}

impl Manager {
    pub fn next_seqno(&self) -> i64 {
        self.next_seqno
    }

    pub fn take_seqno(&mut self) -> i64 {
        let seqno = self.next_seqno;
        self.next_seqno += 1;
        seqno
    }

    pub fn purge(&mut self, range: &KeyRange) {
        self.purging = self.purging.assign(range, Fate::Purged);
    }

    pub fn is_purging(&self, range: &KeyRange) -> bool {
        self.purging
            .segments(range)
            .any(|segment| segment.value == Fate::Purged)
    }

    pub fn owned(&self, range: &KeyRange) -> Vec<Tile<'_, WorkerId>> {
        self.owners.touching(range).collect()
    }

    pub fn owned_by(&self, worker: WorkerId) -> Vec<KeyRange> {
        self.owners
            .all()
            .filter(|tile| *tile.value == worker)
            .map(|tile| tile.range)
            .collect()
    }

    pub fn granules(&self) -> usize {
        self.owners.count()
    }

    pub fn granule(&self, index: usize) -> Option<Tile<'_, WorkerId>> {
        self.owners.nth(index)
    }

    pub fn list(&mut self, listings: &[Listing]) -> Change {
        self.mergers
            .reset_hard(listings.iter().map(|listing| listing.begin.clone()));
        self.territory.replace(listings)
    }

    pub fn relist(&mut self, range: &KeyRange, standing: Standing) -> Change {
        match standing {
            Standing::Blobbed => self.mergers.enclose(range),
            Standing::Outside => self.mergers.open(range),
        }
        self.territory.settle(range, standing)
    }

    pub fn found(&mut self, range: &KeyRange) -> Result<(), ErrorCode> {
        let vacant = self
            .owners
            .touching(range)
            .all(|tile| *tile.value == WorkerId::NOBODY);
        self.owners.lay(range, WorkerId::NOBODY);
        vacant
            .then_some(())
            .ok_or_else(|| Fault::violated("an unsplit range has no owner").code)
    }

    pub fn assign(
        &mut self,
        range: &KeyRange,
        worker: WorkerId,
        assignment: Assignment,
    ) -> Result<Order, ErrorCode> {
        let seqno = self.take_seqno();
        let (pieces, current) = {
            let known = self.owners.at(range.begin());
            (
                self.owners.touching(range).count(),
                known.range == *range && *known.value == worker,
            )
        };
        let dispatch = match (assignment, current) {
            (Assignment::Continue, false) => Dispatch::Outdated,
            (Assignment::Continue, true) => Dispatch::Alongside,
            (Assignment::Normal, _) if self.is_purging(range) => Dispatch::Withheld,
            (Assignment::Normal, _) => Dispatch::Replacing,
        };
        if dispatch != Dispatch::Outdated {
            self.owners.lay(range, worker);
        }
        if assignment == Assignment::Normal {
            self.workforce.shift(worker, 1);
        }
        (pieces == 1 || dispatch == Dispatch::Outdated)
            .then_some(Order { seqno, dispatch })
            .ok_or_else(|| Fault::violated("an assignment covers one granule").code)
    }

    pub fn appoint(&mut self, range: &KeyRange, worker: WorkerId) {
        self.owners.lay(range, worker);
        self.workforce.shift(worker, 1);
    }

    pub fn recall_from(&mut self, range: &KeyRange, worker: WorkerId) -> Recall {
        let seqno = self.take_seqno();
        self.workforce.shift(worker, -1);
        if self.owners.exactly(range) == Some(&worker) {
            self.owners.lay(range, WorkerId::NOBODY);
        }
        Recall {
            seqno,
            owners: vec![worker],
        }
    }

    pub fn recall(&mut self, range: &KeyRange) -> Result<Recall, ErrorCode> {
        let seqno = self.take_seqno();
        let whole = self
            .owners
            .touching(range)
            .all(|tile| !self.truncates(range, &tile));
        let owners: Vec<WorkerId> = self
            .owners
            .touching(range)
            .map(|tile| *tile.value)
            .collect();
        owners
            .iter()
            .for_each(|owner| self.workforce.shift(*owner, -1));
        self.owners.lay(range, WorkerId::NOBODY);
        whole
            .then_some(Recall { seqno, owners })
            .ok_or_else(|| Fault::violated("a recall covers whole granules").code)
    }

    fn truncates(&self, range: &KeyRange, tile: &Tile<'_, WorkerId>) -> bool {
        let exceeds = tile.range.begin() < range.begin() || tile.range.end() > range.end();
        let expected =
            self.territory.within(&tile.range).is_empty() || self.is_purging(&tile.range);
        exceeds && (*tile.value != WorkerId::NOBODY || !expected)
    }

    pub fn judge(
        &mut self,
        report: &Report,
        activities: &[Activity],
    ) -> Result<Verdict, ErrorCode> {
        let evaluation = Evaluation {
            rank: Rank {
                stamp: report.current,
                purpose: match report.request {
                    Request::Split { .. } => Purpose::Split,
                    Request::Merge(_) => Purpose::Merge,
                },
            },
            assigned: report.assigned,
        };
        let precedent = self
            .evaluations
            .precedent(&report.range, evaluation, activities);
        let judgement = match report.request {
            Request::Split { blocked } => {
                Judgement::of_split(precedent, self.mergers.progress(&report.range), blocked)
            }
            Request::Merge(_) => Judgement::of_candidate(precedent),
        };
        if matches!(judgement.verdict, Verdict::Evaluate | Verdict::Nominate) {
            self.evaluations.record(&report.range, evaluation);
        }
        if judgement.candidacy == Candidacy::Withdrawn {
            self.mergers.withdraw(&report.range);
        }
        let nominee = match (judgement.verdict, report.request) {
            (Verdict::Nominate, Request::Merge(granule)) => Some(granule),
            _ => None,
        };
        nominee
            .filter(|_| self.owners.exactly(&report.range).is_some())
            .map_or(Ok(()), |granule| {
                self.mergers.nominate(&report.range, granule)
            })
            .map(|()| judgement.verdict)
    }

    pub fn finish_split(&mut self, range: &KeyRange, stamp: Stamp, assigned: Stamp) {
        self.record(range, stamp, Purpose::Split, assigned);
    }

    fn record(&mut self, range: &KeyRange, stamp: Stamp, purpose: Purpose, assigned: Stamp) {
        let rank = Rank { stamp, purpose };
        self.evaluations
            .record(range, Evaluation { rank, assigned });
    }

    pub fn start_merge(&mut self, run: &[Candidate]) -> Result<Option<KeyRange>, ErrorCode> {
        let range = self
            .mergers
            .may_start(run)?
            .filter(|range| !self.is_purging(range));
        range.iter().for_each(|range| self.mergers.plan(range));
        Ok(range)
    }

    pub fn finish_merge(&mut self, range: &KeyRange, stamp: Stamp) {
        self.mergers.conclude(range);
        self.record(range, stamp, Purpose::Merge, Stamp::default());
    }

    pub fn resume_merge(&mut self, range: &KeyRange, until: Version) -> Result<(), ErrorCode> {
        let first = Stamp { epoch: 1, seqno: 0 };
        self.record(range, first, Purpose::Merge, first);
        self.mergers.resume(range, until)
    }

    pub fn adopt(&mut self, range: &KeyRange, worker: WorkerId) {
        self.owners.lay(range, worker);
    }

    pub fn guard_recovered(&mut self, range: &KeyRange, epoch: i64) {
        let first = Stamp { epoch, seqno: 0 };
        self.record(range, first, Purpose::Recover, first);
    }
}
