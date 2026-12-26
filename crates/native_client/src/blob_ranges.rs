use std::{cell::Cell, mem, ops::ControlFlow};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    tasks::awaited,
};

const UNSUPPORTED: Fault = Fault::genuine(ErrorCode::UNSUPPORTED_OPERATION);
const LATEST: Version = Version(-2);
const NEVER: Version = Version(-1);

async fn retried<T>(
    recover: impl Fn(Fault) -> Operation<()>,
    work: impl AsyncFn() -> Result<T, Fault>,
) -> Result<T, Fault> {
    let mut outcome = work().await;
    while let Err(fault) = &outcome {
        awaited(recover(*fault)).await?;
        outcome = work().await;
    }
    outcome
}

async fn settled(readiness: Option<Operation<()>>) -> Result<(), Fault> {
    match readiness {
        None => Ok(()),
        Some(ready) => awaited(ready).await,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Activity {
    Inactive,
    Active,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Remainder {
    Nothing,
    Some,
}

pub trait Listing: Host {
    fn read(&self) -> Operation<()>;
    fn activities(&self) -> Vec<Activity>;
    fn keep(&self, row: usize);
    fn remainder(&self) -> Remainder;
}

pub async fn list(listing: impl Listing, limit: usize) -> Result<(), Fault> {
    let mut kept = 0;
    let mut remainder = Remainder::Some;
    while remainder == Remainder::Some {
        listing.read().await?;
        let activities = listing.activities();
        let spans = activities.len().saturating_sub(1);
        let mut rows = activities.into_iter().take(spans).enumerate();
        let is_full = rows.any(|(row, activity)| {
            if activity == Activity::Active {
                listing.keep(row);
                kept += 1;
            }
            kept == limit
        });
        remainder = match is_full {
            true => Remainder::Nothing,
            false => listing.remainder(),
        };
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Alignment {
    Crooked,
    Straight,
}

pub trait Purge: Host {
    fn prefer(&self);
    fn read_version(&self) -> Operation<i64>;
    fn reset(&self);
    fn reject_version(&self, version: Version);
    fn tenant_ready(&self) -> Option<Operation<()>>;
    fn enter_tenant(&self);
    fn find_edges(&self) -> Operation<()>;
    fn alignment(&self) -> Alignment;
    fn reject_range(&self, version: Version);
    fn write(&self, version: Version);
    fn commit(&self) -> Operation<()>;
    fn learn_key(&self) -> Operation<()>;
    fn recover(&self, fault: Fault) -> Operation<()>;
}

async fn purge_once(purge: &impl Purge, version: Version) -> Result<(), Fault> {
    purge.find_edges().await?;
    match purge.alignment() {
        Alignment::Crooked => {
            purge.reject_range(version);
            Err(UNSUPPORTED)
        }
        Alignment::Straight => {
            purge.write(version);
            purge.commit().await?;
            purge.learn_key().await
        }
    }
}

pub async fn purge(purge: impl Purge, wanted: Version) -> Result<(), Fault> {
    purge.prefer();
    let recover = |fault| purge.recover(fault);
    let version = match wanted == LATEST {
        false => wanted,
        true => {
            let latest = retried(recover, async || purge.read_version().await).await?;
            purge.reset();
            Version(latest)
        }
    };
    match version.0 <= 0 {
        true => {
            purge.reject_version(version);
            Err(UNSUPPORTED)
        }
        false => {
            settled(purge.tenant_ready()).await?;
            purge.enter_tenant();
            retried(recover, async || purge_once(&purge, version).await).await
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Presence {
    Absent,
    Present,
}

pub trait Outlasting: Host {
    fn read(&self) -> Operation<()>;
    fn presence(&self) -> Presence;
    fn watch(&self);
    fn commit(&self) -> Operation<()>;
    fn changed(&self) -> Operation<()>;
    fn reset(&self);
    fn recover(&self, fault: Fault) -> Operation<()>;
}

async fn outlast_once(outlasting: &impl Outlasting) -> Result<Presence, Fault> {
    outlasting.read().await?;
    let presence = outlasting.presence();
    if presence == Presence::Present {
        outlasting.watch();
        outlasting.commit().await?;
        outlasting.changed().await?;
        outlasting.reset();
    }
    Ok(presence)
}

pub async fn outlast(outlasting: impl Outlasting) -> Result<(), Fault> {
    let recover = |fault| outlasting.recover(fault);
    let mut presence = Presence::Present;
    while presence == Presence::Present {
        presence = retried(recover, async || outlast_once(&outlasting).await).await?;
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Span {
    pub begin: Bytes,
    pub end: Bytes,
}

impl Span {
    fn at(key: Bytes) -> Self {
        Self {
            begin: key.clone(),
            end: key,
        }
    }

    fn is_empty(&self) -> bool {
        self.begin >= self.end
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Coverage {
    Complete,
    Broken,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cover {
    pub spans: Vec<Span>,
    pub coverage: Coverage,
    region: Span,
    granules: usize,
    batch: usize,
}

impl Cover {
    pub fn of(begin: Bytes, granules: Vec<Span>, batch: usize) -> Self {
        let start = Self {
            spans: Vec::new(),
            coverage: Coverage::Complete,
            region: Span::at(begin),
            granules: 0,
            batch,
        };
        match granules.into_iter().try_fold(start, Self::extended) {
            ControlFlow::Break(cover) => cover,
            ControlFlow::Continue(cover) if cover.region.is_empty() => cover,
            ControlFlow::Continue(cover) => cover.closed(),
        }
    }

    fn extended(mut self, granule: Span) -> ControlFlow<Self, Self> {
        match granule.begin > self.region.end {
            true => {
                self.coverage = Coverage::Broken;
                ControlFlow::Break(self)
            }
            false => {
                self.region.end = granule.end;
                self.granules += 1;
                ControlFlow::Continue(match self.granules == self.batch {
                    true => self.closed(),
                    false => self,
                })
            }
        }
    }

    fn closed(mut self) -> Self {
        let next = Span::at(self.region.end.clone());
        self.spans.push(mem::replace(&mut self.region, next));
        self.granules = 0;
        self
    }
}

pub trait Verifying: Host {
    fn read_version(&self) -> Operation<i64>;
    fn reject_version(&self, version: Version);
    fn tenant_ready(&self) -> Option<Operation<()>>;
    fn enter_tenant(&self);
    fn range(&self) -> Span;
    fn load(&self, begin: &Bytes) -> Operation<()>;
    fn granules(&self) -> Vec<Span>;
    fn check(&self, span: &Span, version: Option<Version>);
    fn checked(&self) -> Operation<i64>;
    fn recover(&self, fault: Fault) -> Operation<()>;
    fn settle(&self, version: Version);
}

enum Walk {
    Going { from: Bytes, checked: Version },
    Done(Version),
}

async fn walk(
    verifying: &impl Verifying,
    from: Bytes,
    version: Option<Version>,
    batch: usize,
) -> Result<Walk, Fault> {
    let recover = |fault| verifying.recover(fault);
    retried(recover, async || verifying.load(&from).await).await?;
    let granules = verifying.granules();
    let is_empty = granules.is_empty();
    let cover = Cover::of(from, granules, batch);
    cover
        .spans
        .iter()
        .for_each(|span| verifying.check(span, version));
    match is_empty || cover.coverage == Coverage::Broken {
        true => Ok(Walk::Done(NEVER)),
        false => match verifying.checked().await {
            Ok(checked) => Ok(Walk::Going {
                from: cover.region.end,
                checked: Version(checked),
            }),
            Err(fault) if fault.code == ErrorCode::BLOB_GRANULE_TRANSACTION_TOO_OLD => {
                Ok(Walk::Done(NEVER))
            }
            Err(fault) => Err(fault),
        },
    }
}

async fn wanted_version(
    verifying: &impl Verifying,
    version: Option<Version>,
) -> Result<Option<Version>, Fault> {
    let version = match version {
        Some(LATEST) => {
            let recover = |fault| verifying.recover(fault);
            let latest = retried(recover, async || verifying.read_version().await).await?;
            Some(Version(latest))
        }
        version => version,
    };
    match version {
        Some(version) if version.0 <= 0 => {
            verifying.reject_version(version);
            Err(UNSUPPORTED)
        }
        version => Ok(version),
    }
}

pub async fn verify(
    verifying: impl Verifying,
    version: Option<Version>,
    batch: usize,
) -> Result<(), Fault> {
    let version = wanted_version(&verifying, version).await?;
    settled(verifying.tenant_ready()).await?;
    verifying.enter_tenant();
    let range = verifying.range();
    let mut progress = Walk::Going {
        from: range.begin,
        checked: NEVER,
    };
    while let Walk::Going { from, checked } = progress {
        progress = match from >= range.end {
            true => Walk::Done(checked),
            false => walk(&verifying, from, version, batch).await?,
        };
        if let Walk::Done(version) = progress {
            verifying.settle(version);
        }
    }
    Ok(())
}

pub trait Checking: Host {
    fn read_version(&self) -> Operation<i64>;
    fn summarize(&self, version: Version) -> Operation<()>;
    fn recover(&self, fault: Fault) -> Operation<()>;
    fn settle(&self, version: Version);
}

pub async fn check(checking: impl Checking, version: Option<Version>) -> Result<(), Fault> {
    let known = Cell::new(version);
    let recover = |fault| checking.recover(fault);
    let version = retried(recover, async || {
        let version = match known.get() {
            Some(version) => version,
            None => Version(checking.read_version().await?),
        };
        known.set(Some(version));
        checking.summarize(version).await.map(|()| version)
    });
    checking.settle(version.await?);
    Ok(())
}

pub trait Census: Host {
    fn tenant_ready(&self) -> Option<Operation<()>>;
    fn enter_tenant(&self);
    fn read(&self) -> Operation<()>;
    fn recover(&self, fault: Fault) -> Operation<()>;
    fn publish(&self);
}

pub async fn take_census(census: impl Census) -> Result<(), Fault> {
    settled(census.tenant_ready()).await?;
    census.enter_tenant();
    let recover = |fault| census.recover(fault);
    retried(recover, async || census.read().await).await?;
    census.publish();
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Refused,
    Done,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Progress {
    Idle,
    Busy,
}

pub trait Restoring: Host {
    fn read(&self) -> Operation<()>;
    fn progress(&self) -> Result<Progress, Fault>;
    fn write(&self);
    fn commit(&self) -> Operation<()>;
    fn recover(&self, fault: Fault) -> Operation<()>;
    fn settle(&self, verdict: Verdict);
}

pub async fn restore(restoring: impl Restoring) -> Result<(), Fault> {
    let recover = |fault| restoring.recover(fault);
    let verdict = retried(recover, async || {
        restoring.read().await?;
        match restoring.progress()? {
            Progress::Busy => Ok(Verdict::Refused),
            Progress::Idle => {
                restoring.write();
                restoring.commit().await.map(|()| Verdict::Done)
            }
        }
    });
    restoring.settle(verdict.await?);
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Wish {
    Clear,
    Mark,
}

pub trait Marking: Host {
    fn tenant_ready(&self) -> Option<Operation<()>>;
    fn enter_tenant(&self);
    fn range(&self) -> Span;
    fn find_begin(&self) -> Operation<()>;
    fn find_end(&self) -> Operation<()>;
    fn found(&self) -> Option<Span>;
    fn write(&self) -> Operation<()>;
    fn write_log(&self);
    fn commit(&self) -> Operation<()>;
    fn recover(&self, fault: Fault) -> Operation<()>;
    fn settle(&self, verdict: Verdict);
}

fn verdict_if(is_done: bool) -> Verdict {
    match is_done {
        true => Verdict::Done,
        false => Verdict::Refused,
    }
}

async fn objection(marking: &impl Marking, wish: Wish) -> Result<Option<Verdict>, Fault> {
    let range = marking.range();
    marking.find_begin().await?;
    match (wish, marking.found()) {
        (Wish::Mark, None) => Ok(None),
        (Wish::Mark, Some(found)) => Ok(Some(verdict_if(found == range))),
        (Wish::Clear, None) => Ok(Some(Verdict::Done)),
        (Wish::Clear, Some(found)) if found.begin < range.begin => Ok(Some(Verdict::Refused)),
        (Wish::Clear, Some(_)) => {
            marking.find_end().await?;
            Ok(marking
                .found()
                .filter(|found| found.begin < range.end)
                .map(|_| Verdict::Refused))
        }
    }
}

async fn mark_once(marking: &impl Marking, wish: Wish) -> Result<Verdict, Fault> {
    match objection(marking, wish).await? {
        Some(verdict) => Ok(verdict),
        None => {
            marking.write().await?;
            marking.write_log();
            marking.commit().await.map(|()| Verdict::Done)
        }
    }
}

pub async fn mark(marking: impl Marking, wish: Wish) -> Result<(), Fault> {
    settled(marking.tenant_ready()).await?;
    marking.enter_tenant();
    let recover = |fault| marking.recover(fault);
    let verdict = retried(recover, async || mark_once(&marking, wish).await).await?;
    marking.settle(verdict);
    Ok(())
}

pub trait Flushing: Host {
    fn tenant_ready(&self) -> Option<Operation<()>>;
    fn enter_tenant(&self);
    fn read_version(&self) -> Option<Operation<()>>;
    fn flush(&self) -> Operation<()>;
    fn settle(&self, verdict: Verdict);
}

pub async fn flush(flushing: impl Flushing) -> Result<(), Fault> {
    settled(flushing.tenant_ready()).await?;
    flushing.enter_tenant();
    settled(flushing.read_version()).await?;
    let verdict = match flushing.flush().await {
        Ok(()) => Ok(Verdict::Done),
        Err(fault) if fault.code == ErrorCode::BLOB_GRANULE_TRANSACTION_TOO_OLD => {
            Ok(Verdict::Refused)
        }
        Err(fault) => Err(fault),
    }?;
    flushing.settle(verdict);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn span(begin: &'static str, end: &'static str) -> Span {
        Span {
            begin: Bytes::from(begin),
            end: Bytes::from(end),
        }
    }

    #[test]
    fn granules_are_checked_in_batches_up_to_the_first_gap() {
        let granules = vec![span("a", "b"), span("b", "c"), span("c", "d")];
        let cover = Cover::of(Bytes::from("a"), granules, 2);
        assert_eq!(cover.spans, [span("a", "c"), span("c", "d")]);
        assert_eq!(cover.region, span("d", "d"));

        let granules = vec![span("a", "b"), span("b", "c"), span("d", "e")];
        let cover = Cover::of(Bytes::from("a"), granules, 2);
        assert_eq!(cover.spans, [span("a", "c")]);
        assert_eq!(cover.coverage, Coverage::Broken);
    }
}
