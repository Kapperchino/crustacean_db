use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_storage::table::Extent;
use futures::future::LocalBoxFuture;

use crate::{scan::Stored, visit::Rows};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Finding {
    Agreement,
    Corruption,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Progress {
    Partial,
    Finished,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
#[repr(C)]
pub struct Pace {
    pub last_wait: f64,
    pub total_wait: f64,
}

pub trait Desk {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn range(&self) -> KeyRange;
    fn take_slot(&self) -> Operation<()>;
    fn hold_slot(&self);
    fn open(&self);
    fn throttle(&self, bytes: i64) -> Operation<()>;
    fn recover(&self, fault: &Fault) -> Operation<()>;
    fn restart(&self);
    fn read(&self, range: &KeyRange) -> Operation<()>;
    fn persist(&self, finding: Finding, range: &KeyRange) -> Operation<()>;
    fn accept(&self);
    fn refuse(&self, code: ErrorCode);
    fn report_partial(&self, claim: &KeyRange, pace: Pace);
    fn report_failure(&self, fault: &Fault, reason: &'static str, pace: Pace, elapsed: f64);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    Admitted,
    Refused,
}

pub trait Audit {
    type Desk: Desk;
    fn desk(&self) -> &Self::Desk;
    fn admit(&self) -> Admission;
    fn round(&mut self, pace: Pace, since: f64) -> LocalBoxFuture<'_, Result<Progress, Fault>>;
    fn abandon_round(&mut self);
    fn bytes(&self) -> i64;
    fn close_round(&mut self);
    fn reason(&self) -> &'static str;
    fn close(&mut self);
}

async fn examine<A: Audit>(audit: &mut A, pace: &mut Pace, since: f64) -> Result<(), Fault> {
    let mut progress = Progress::Partial;
    while progress == Progress::Partial {
        progress = match audit.round(*pace, since).await {
            Ok(progress) => progress,
            Err(fault) => {
                audit.abandon_round();
                audit.desk().recover(&fault).await?;
                Progress::Partial
            }
        };
        if progress == Progress::Partial {
            let before = audit.desk().host().now();
            audit.desk().throttle(audit.bytes()).await?;
            pace.last_wait = audit.desk().host().now() - before;
            pace.total_wait += pace.last_wait;
            audit.close_round();
        }
    }
    Ok(())
}

fn answer(code: ErrorCode) -> ErrorCode {
    match code {
        ErrorCode::AUDIT_STORAGE_CANCELLED | ErrorCode::AUDIT_STORAGE_TASK_OUTDATED => code,
        _ => ErrorCode::AUDIT_STORAGE_FAILED,
    }
}

pub(crate) async fn inspect(mut audit: impl Audit) -> Result<(), Fault> {
    audit.desk().take_slot().await?;
    match audit.admit() {
        Admission::Refused => {}
        Admission::Admitted => {
            audit.desk().hold_slot();
            audit.desk().open();
            let since = audit.desk().host().now();
            let mut pace = Pace::default();
            let examined = examine(&mut audit, &mut pace, since).await;
            if let Err(fault) = examined {
                let elapsed = audit.desk().host().now() - since;
                audit
                    .desk()
                    .report_failure(&fault, audit.reason(), pace, elapsed);
                audit.close();
                audit.desk().refuse(answer(fault.code));
            }
            audit.close();
        }
    }
    Ok(())
}

pub(crate) fn overlap(range: &KeyRange, other: &KeyRange) -> KeyRange {
    range.since(other.begin()).until(other.end())
}

pub(crate) fn within(ranges: &[KeyRange], claim: &KeyRange) -> Vec<KeyRange> {
    ranges
        .iter()
        .map(|range| overlap(range, claim))
        .filter(|range| !range.is_empty())
        .collect()
}

pub fn joined(mut ranges: Vec<KeyRange>) -> Vec<KeyRange> {
    ranges.sort_by(|left, right| left.begin().cmp(right.begin()));
    ranges
        .into_iter()
        .fold(Vec::new(), |mut joined: Vec<KeyRange>, range| {
            match joined.last_mut() {
                Some(last) if range.begin() <= last.end() => {
                    *last = KeyRange::covering(
                        last.begin().clone(),
                        [last.end().max(range.end()).clone()],
                    );
                }
                _ => joined.push(range),
            }
            joined
        })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mismatch {
    pub left: Option<KeyRange>,
    pub right: Option<KeyRange>,
}

impl Mismatch {
    fn between(left: Option<&KeyRange>, right: Option<&KeyRange>) -> Self {
        Self {
            left: left.cloned(),
            right: right.cloned(),
        }
    }

    pub fn find(mut left: Vec<KeyRange>, mut right: Vec<KeyRange>) -> Option<Self> {
        left.sort_by(|one, other| one.begin().cmp(other.begin()));
        right.sort_by(|one, other| one.begin().cmp(other.begin()));
        let heads = Self::between(left.first(), right.first());
        let tails = Self::between(left.last(), right.last());
        match (&heads, &tails) {
            (
                Self {
                    left: Some(first),
                    right: Some(other_first),
                },
                Self {
                    left: Some(last),
                    right: Some(other_last),
                },
            ) => match (
                first.begin() == other_first.begin(),
                last.end() == other_last.end(),
            ) {
                (false, _) => Some(heads),
                (true, false) => Some(tails),
                (true, true) => Self::inside(&left, &right),
            },
            (
                Self {
                    left: None,
                    right: None,
                },
                _,
            ) => None,
            _ => Some(heads),
        }
    }

    fn inside(left: &[KeyRange], right: &[KeyRange]) -> Option<Self> {
        let mut lefts = left.iter().peekable();
        let mut rights = right.iter().peekable();
        let mut left_begin = left.first()?.begin();
        let mut right_begin = right.first()?.begin();
        let mut found = None;
        while let (Some(one), Some(other), None) = (lefts.peek(), rights.peek(), &found) {
            let (one, other) = (*one, *other);
            if left_begin == right_begin {
                let end = one.end().min(other.end());
                left_begin = lefts
                    .next_if(|range| range.end() == end)
                    .and_then(|_| lefts.peek())
                    .map_or(end, |range| range.begin());
                right_begin = rights
                    .next_if(|range| range.end() == end)
                    .and_then(|_| rights.peek())
                    .map_or(end, |range| range.begin());
            } else {
                found = Some(Self::between(Some(one), Some(other)));
            }
        }
        found
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Verdict {
    Agreeing,
    OutOfRange,
    DifferentKeys,
    DifferentValues,
    MissingLocally,
    MissingRemotely,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Comparison {
    pub verdict: Verdict,
    pub agreed: usize,
    pub covered: Bytes,
}

impl Comparison {
    pub fn between(range: &KeyRange, begin: &Bytes, local: &impl Rows, remote: &impl Rows) -> Self {
        let is_inside = |key: &[u8]| range.begin() <= key && key < range.end();
        let agreed = local
            .rows()
            .iter()
            .zip(remote.rows())
            .take_while(|(one, other)| {
                is_inside(one.key()) && one.key() == other.key() && one.value() == other.value()
            })
            .count();
        let last = agreed.checked_sub(1).map_or_else(
            || begin.clone(),
            |row| Bytes::copy_from_slice(local.rows()[row].key()),
        );
        let verdict = match (local.rows().get(agreed), remote.rows().get(agreed)) {
            (Some(one), Some(other)) => {
                match (
                    is_inside(one.key()) && is_inside(other.key()),
                    one.key() == other.key(),
                ) {
                    (false, _) => Verdict::OutOfRange,
                    (true, false) => Verdict::DifferentKeys,
                    (true, true) => Verdict::DifferentValues,
                }
            }
            (None, Some(_)) if local.extent() == Extent::Exhausted => Verdict::MissingLocally,
            (Some(_), None) if remote.extent() == Extent::Exhausted => Verdict::MissingRemotely,
            _ => Verdict::Agreeing,
        };
        Self {
            verdict,
            agreed,
            covered: successor(&last),
        }
    }
}
