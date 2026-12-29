use std::{cell::Cell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Rows, Selection, Transaction, persevere, persevere_unless},
    uid::Uid,
};
use crustacean_blob::{
    evaluation::{Stamp, Verdict},
    lineage::{Ancestor, GranuleId},
    manager::{Report, Request},
    merging::Identity,
    splitting::{Heat, Occasion, thin_out},
};
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    protocol::Direction,
    version::Version,
};
use crustacean_management::office::Office;
use crustacean_runtime::{eventual::Eventual, fault::Fault};

use crate::{
    manager::{
        desk::{Desk, SYSTEM_WRITER},
        halting::{Halted, unless_moot},
        ledger::{MERGE_BOUNDARIES, SplitPoints, encoded_buddy, placed, unplaced},
        placing::Reception,
        ranging::Occasioned,
        world::{Counter, Keeping, Work, World},
    },
    records::{
        FileKey, Kind, Lease, MAPPING, SplitKey, encoded_history, encoded_owner, encoded_stage,
        history_key,
    },
    regions::{Portion, Regions, Remainder, assign},
    shelves::Purging,
    worker::world::{Notice, Pace, Status},
};

const RETIRED: i64 = i64::MAX;
const INITIALIZED: u32 = 1;
const PLENTY: usize = 10_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Commitment {
    Untried,
    Attempted,
}

struct Refinement {
    granule: GranuleId,
    range: KeyRange,
    lease: Stamp,
    middle: Bytes,
}

struct Growth {
    worker: Uid,
    granule: GranuleId,
    range: KeyRange,
    since: Version,
    heat: Heat,
    original: Stamp,
}

fn joined(first: SplitPoints, second: SplitPoints) -> Vec<Bytes> {
    let rest = second.keys.into_iter().skip(1);
    first.keys.into_iter().chain(rest).collect()
}

impl<W: World> Desk<W> {
    fn hand_out(self: &Rc<Self>, range: &KeyRange, points: &SplitPoints) -> Result<(), Fault> {
        self.revoke(range, Keeping::Kept)?;
        points
            .ranges()?
            .iter()
            .try_for_each(|piece| self.assign(piece, None))
    }

    fn mark_buddy(
        &self,
        transaction: &Work<W>,
        points: &SplitPoints,
        key: &Bytes,
    ) -> Result<(), Fault> {
        match points.buddies.contains(key) {
            true => transaction.set(&placed(MERGE_BOUNDARIES, key), &encoded_buddy()),
            false => Ok(()),
        }
    }

    async fn check_lease(
        &self,
        transaction: &Work<W>,
        refinement: &Refinement,
        commitment: Commitment,
    ) -> Result<Commitment, Halted> {
        let stored = transaction.get(&Lease::key(&refinement.range)).await?;
        let stored = stored.ok_or_else(|| Fault::violated("a granule has a lease"))?;
        let lease = Lease::decoded(&stored)?;
        let ours = Lease {
            stamp: Stamp {
                epoch: self.epoch.get(),
                seqno: RETIRED,
            },
            granule: refinement.granule,
        };
        let expected = Lease {
            stamp: refinement.lease,
            granule: refinement.granule,
        };
        match (lease == expected, commitment) {
            (true, _) if lease.stamp.epoch > self.epoch.get() => {
                self.step_down();
                Err(Halted::Moot)
            }
            (true, _) => Ok(Commitment::Untried),
            (false, Commitment::Attempted) if lease == ours => Ok(Commitment::Attempted),
            (false, _) => Err(Halted::Moot),
        }
    }

    async fn record_refinement(
        &self,
        transaction: &Work<W>,
        refinement: &Refinement,
        points: &SplitPoints,
        commitment: &Cell<Commitment>,
    ) -> Result<(), Halted> {
        let (range, granule) = (&refinement.range, refinement.granule);
        self.check_lock(transaction).await?;
        let native = self.world.beneath(transaction);
        if self.purging(transaction, range).await? != Purging::Untouched {
            self.world.report(
                self.event(c"GranuleSplitReEvalCancelledForcePurge")
                    .detail(c"GranuleRange", range),
            );
            self.destroy_feed(&native, granule, range).await?;
            transaction.commit().await?;
            Err(Halted::Moot)?;
        }
        let files = transaction.scan(&FileKey::all_of(granule), 1).await?;
        if !files.every().is_empty() {
            Err(Halted::Moot)?;
        }
        let known = self
            .check_lease(transaction, refinement, commitment.get())
            .await?;
        match known {
            Commitment::Attempted => Ok(()),
            Commitment::Untried => {
                let portion = Portion {
                    rows: 3,
                    bytes: None,
                };
                let mapped = Regions::read(transaction, MAPPING, range, portion).await?;
                if mapped.boundaries.len() > 2 || mapped.remainder == Remainder::More {
                    Err(Halted::Moot)?;
                }
                let retired = Lease {
                    stamp: Stamp {
                        epoch: self.epoch.get(),
                        seqno: RETIRED,
                    },
                    granule,
                };
                transaction.set(&Lease::key(range), &retired.encoded())?;
                let nobody = encoded_owner(Uid::default());
                for piece in points.ranges()? {
                    let begin = piece.begin().clone();
                    assign(transaction.clone(), MAPPING, piece, nobody.clone()).await?;
                    self.mark_buddy(transaction, points, &begin)?;
                }
                self.destroy_feed(&native, granule, range).await?;
                commitment.set(Commitment::Attempted);
                transaction.commit().await?;
                Ok(())
            }
        }
    }

    async fn refine(self: Rc<Self>, refinement: Refinement) -> Result<(), Fault> {
        let Refinement { range, middle, .. } = &refinement;
        self.world.report(
            self.event(c"BMCheckInitialSplitTooBig")
                .detail(c"Granule", range)
                .detail(c"ProposedSplitKey", middle),
        );
        match range.begin() < middle && middle < range.end() {
            true => Ok(()),
            false => Err(Fault::violated("a proposed split lies within its granule")),
        }?;
        let [first, second] = [range.until(middle), range.since(middle)].map(|half| {
            let desk = self.clone();
            Eventual::launch(async move { desk.split(&half, Occasioned::FIRST).await })
        });
        let first = first.await?.dividing(&range.until(middle))?;
        let second = second.await?.dividing(&range.since(middle))?;
        let points = self.align(range, joined(first, second)).await?;
        match points.keys.len() > 2 {
            true => Ok(()),
            false => Err(Fault::violated("a granule that is too big is split")),
        }?;
        let commitment = Cell::new(Commitment::Untried);
        let transaction = self.world.database().begin(Dialect::ReadsItsWrites);
        let recorded = persevere(&transaction, SYSTEM_WRITER, async |transaction| {
            unless_moot(
                self.record_refinement(transaction, &refinement, &points, &commitment)
                    .await,
            )
        })
        .await?;
        match recorded {
            None => Ok(()),
            Some(()) => {
                self.risk_restart(5).await?;
                self.hand_out(range, &points)
            }
        }
    }

    fn keep_whole(self: &Rc<Self>, growth: &Growth) -> Result<(), Fault> {
        let stamp = Stamp {
            epoch: self.epoch.get(),
            seqno: self.ask(|manager| manager.next_seqno()) - 1,
        };
        let range = &growth.range;
        match self.prolong(range, growth.worker)? {
            Reception::Accepted => {
                self.tell(|manager| manager.finish_split(range, stamp, growth.original));
                self.supersede_evaluation(range, None);
            }
            Reception::Outdated => {}
        }
        Ok(())
    }

    async fn thin_out(&self, range: &KeyRange, points: SplitPoints) -> Result<SplitPoints, Fault> {
        let fanout = self.knobs.split_fanout;
        let within = |points: &SplitPoints| points.keys.len() <= fanout + 1;
        match within(&points) {
            true => Ok(points),
            false => {
                let keys = &points.keys;
                let inner = thin_out(keys.len() - 2, fanout - 1).map_err(Fault::genuine)?;
                let kept = keys
                    .first()
                    .into_iter()
                    .chain(inner.iter().map(|place| &keys[place + 1]))
                    .chain(keys.last())
                    .cloned()
                    .collect();
                let aligned = self.align(range, kept).await?;
                match within(&aligned) {
                    true => Ok(aligned),
                    false => Err(Fault::violated("a split has a bounded fanout")),
                }
            }
        }
    }

    async fn earlier_heirs(
        &self,
        transaction: &Work<W>,
        growth: &Growth,
    ) -> Result<Option<SplitPoints>, Fault> {
        let fanout = self.knobs.split_fanout;
        let own = SplitKey::all_of(growth.granule);
        let known = transaction.scan(&own, fanout + 2).await?;
        let overflows = matches!(known, Rows::Limited(_)) || known.clone().every().len() > fanout;
        let known = match overflows {
            true => transaction.scan(&own, PLENTY).await?.complete()?,
            false => known.every(),
        };
        match known.len() {
            0 => Ok(None),
            count => {
                let range = &growth.range;
                let mapped = KeyRange::new(
                    placed(MAPPING, range.begin()),
                    placed(MAPPING, &successor(range.end())),
                )
                .map_err(Fault::genuine)?;
                let mapped = transaction.scan(&mapped, count + 2).await?.complete()?;
                let keys = mapped
                    .iter()
                    .map(|row| unplaced(MAPPING, &row.key))
                    .collect::<Result<Vec<_>, _>>()?;
                match keys.len() == count + 1 {
                    true => SplitPoints::plain(keys).dividing(range).map(Some),
                    false => Err(Fault::violated("each heir of a split has a piece")),
                }
            }
        }
    }

    async fn end_of_files(
        &self,
        transaction: &Work<W>,
        granule: GranuleId,
    ) -> Result<Version, Fault> {
        let selection = Selection {
            rows: Some(1),
            direction: Direction::Reverse,
            ..Selection::from(&FileKey::all_of(granule))
        };
        let last = transaction.select(&selection).await?.every();
        let last = last
            .first()
            .map(|row| FileKey::decoded(&row.key))
            .transpose()?;
        last.filter(|last| last.granule == granule && last.kind == Kind::Delta)
            .map(|last| last.version)
            .ok_or_else(|| Fault::violated("a split granule ends with a delta file"))
    }

    async fn record_growth(
        &self,
        transaction: &Work<W>,
        growth: &Growth,
        points: &SplitPoints,
        heirs: &[GranuleId],
    ) -> Result<SplitPoints, Halted> {
        let range = &growth.range;
        self.check_lock(transaction).await?;
        if self.purging(transaction, range).await? != Purging::Untouched {
            self.world.report(
                self.event(c"GranuleSplitCancelledForcePurge")
                    .detail(c"GranuleRange", range),
            );
            Err(Halted::Moot)?;
        }
        match self.earlier_heirs(transaction, growth).await? {
            Some(earlier) => Ok(earlier),
            None => {
                let key = Lease::key(range);
                let stored = transaction.get(&key).await?;
                let stored = stored.ok_or_else(|| Fault::violated("a granule has a lease"))?;
                let lease = Lease::decoded(&stored)?;
                if lease.stamp.epoch > self.epoch.get() {
                    self.step_down();
                    Err(Halted::Moot)?;
                }
                let retired = Lease {
                    stamp: Stamp {
                        epoch: self.epoch.get(),
                        seqno: RETIRED,
                    },
                    ..lease
                };
                transaction.set(&key, &retired.encoded())?;
                let split_at = self.end_of_files(transaction, growth.granule).await?;
                let parent = Ancestor {
                    range: range.clone(),
                    since: growth.since,
                };
                let owner = encoded_owner(growth.worker);
                for (piece, child) in points.ranges()?.into_iter().zip(heirs) {
                    let split = SplitKey {
                        parent: growth.granule,
                        child: *child,
                    };
                    transaction.stamp(&split.encoded(), &encoded_stage(INITIALIZED))?;
                    self.mark_buddy(transaction, points, piece.begin())?;
                    let history = encoded_history(*child, std::slice::from_ref(&parent));
                    transaction.set(&history_key(&piece, split_at), &history)?;
                    assign(transaction.clone(), MAPPING, piece, owner.clone()).await?;
                }
                transaction.commit().await?;
                self.risk_restart(6).await?;
                self.soften(points.buddies.iter());
                Ok(points.clone())
            }
        }
    }

    async fn divide_grown(self: &Rc<Self>, growth: Growth) -> Result<(), Fault> {
        let range = &growth.range;
        let transaction = self.world.database().begin(Dialect::ReadsItsWrites);
        let occasioned = Occasioned {
            heat: growth.heat,
            occasion: Occasion::Growth,
        };
        let points = self.split(range, occasioned).await?;
        match points.keys.len() {
            2 => self.keep_whole(&growth),
            _ => {
                let points = self.thin_out(range, points).await?.dividing(range)?;
                let office = self.world.office();
                let heirs: Vec<GranuleId> = (0..points.pieces())
                    .map(|_| GranuleId(office.unique_id().0))
                    .collect();
                let recorded = persevere_unless(
                    &transaction,
                    &[],
                    |fault| *fault == Fault::genuine(ErrorCode::GRANULE_ASSIGNMENT_CONFLICT),
                    async |transaction| {
                        transaction.reset()?;
                        SYSTEM_WRITER
                            .iter()
                            .try_for_each(|privilege| transaction.claim(*privilege))?;
                        unless_moot(
                            self.record_growth(transaction, &growth, &points, &heirs)
                                .await,
                        )
                    },
                )
                .await;
                match recorded {
                    Ok(Some(points)) => self.finish_growth(&growth, &points),
                    Ok(None) => Ok(()),
                    Err(fault) if fault.code == ErrorCode::GRANULE_ASSIGNMENT_CONFLICT => {
                        self.step_down();
                        Ok(())
                    }
                    Err(fault) => Err(fault),
                }
            }
        }
    }

    fn finish_growth(self: &Rc<Self>, growth: &Growth, points: &SplitPoints) -> Result<(), Fault> {
        let range = &growth.range;
        self.world.count(Counter::Splits, 1);
        if growth.heat == Heat::WriteHot {
            self.world.count(Counter::WriteHotSplits, 1);
        }
        let stamp = Stamp {
            epoch: self.epoch.get(),
            seqno: self.ask(|manager| manager.next_seqno()),
        };
        self.hand_out(range, points)?;
        self.tell(|manager| manager.finish_split(range, stamp, growth.original));
        self.supersede_evaluation(range, None);
        Ok(())
    }

    pub fn heed(self: &Rc<Self>, worker: Uid, status: Status) -> Result<(), Fault> {
        let range = status.range.clone();
        let report = Report {
            range: range.clone(),
            current: status.continued,
            assigned: status.original,
            request: match status.notice {
                Notice::Split(_) | Notice::TooBig => Request::Split {
                    blocked: status.blocked,
                },
                Notice::Mergeable => Request::Merge(Identity {
                    id: status.granule,
                    since: status.since,
                }),
            },
        };
        let activities = self.evaluation_activities(&range);
        let verdict = self
            .tell(|manager| manager.judge(&report, &activities))
            .map_err(Fault::genuine)?;
        match verdict {
            Verdict::Ignore => {}
            Verdict::Recall => {
                let stamp = Stamp {
                    epoch: status.continued.epoch,
                    seqno: status.continued.seqno + 1,
                };
                self.send_revocation(&range, worker, Keeping::Kept, stamp);
            }
            Verdict::KeepFlushing => {
                self.prolong(&range, worker)?;
            }
            Verdict::Evaluate => {
                let evaluation = self.evaluate(worker, status)?;
                self.supersede_evaluation(&range, Some(evaluation));
            }
            Verdict::Nominate => self.supersede_evaluation(&range, None),
        }
        Ok(())
    }

    fn evaluate(self: &Rc<Self>, worker: Uid, status: Status) -> Result<Eventual<()>, Fault> {
        let desk = self.clone();
        match (status.notice, status.proposed_split) {
            (Notice::TooBig, Some(middle)) => Ok(Eventual::launch(desk.refine(Refinement {
                granule: status.granule,
                range: status.range,
                lease: status.original,
                middle,
            }))),
            (Notice::TooBig, None) => Err(Fault::violated("a big granule proposes a split")),
            (Notice::Split(pace), _) => {
                let growth = Growth {
                    worker,
                    granule: status.granule,
                    range: status.range,
                    since: status.since,
                    heat: match pace {
                        Pace::Usual => Heat::Normal,
                        Pace::WriteHot => Heat::WriteHot,
                    },
                    original: status.original,
                };
                Ok(Eventual::launch(async move {
                    match desk.is_purging(&growth.range) {
                        true => Ok(()),
                        false => desk.divide_grown(growth).await,
                    }
                }))
            }
            (Notice::Mergeable, _) => Err(Fault::violated("only splits are evaluated")),
        }
    }
}
