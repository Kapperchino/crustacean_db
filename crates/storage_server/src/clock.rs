use std::ffi::CStr;

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::future::{Either, select};

pub const LATEST: Version = Version(-2);
const REPORTED_WAITS: f64 = 0.001;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pace {
    Current,
    Behind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Wanted {
    pub committed: Option<Version>,
    pub read: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    Now(Version),
    Once(Version),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Place {
    ReadValue,
    ReadRange,
    ReadStream,
    ReadKey,
    ReadMapped,
    Gather,
    Locate,
    Wait,
}

pub trait Clock {
    type Host: Host;
    type Span;
    fn host(&self) -> &Self::Host;
    fn server(&self) -> [u64; 2];
    fn newest(&self) -> Version;
    fn oldest(&self) -> Version;
    fn pace(&self) -> Pace;
    fn patience(&self) -> f64;
    fn reaching(&self, version: Version) -> Operation<()>;
    fn span(&self, place: Place, parent: Option<&Self::Span>) -> Self::Span;

    fn lateness(&self) -> &'static CStr {
        c"ShardServerFutureVersion1000x"
    }
}

pub async fn admit<C: Clock>(
    clock: &C,
    wanted: Wanted,
    parent: Option<&C::Span>,
) -> Result<Version, Fault> {
    let admitted = match judge(clock, wanted)? {
        Verdict::Now(version) => version,
        Verdict::Once(version) => {
            report_wait(clock);
            let _span = clock.span(Place::Wait, parent);
            reach(clock, version).await?;
            still_kept(clock, version)?
        }
    };
    (clock.oldest() <= admitted && admitted <= clock.newest())
        .then_some(admitted)
        .ok_or_else(|| Fault::violated("a read happens at a version that is kept"))
}

pub async fn admit_any_age(clock: &impl Clock, version: Version) -> Result<Version, Fault> {
    let version = resolved(clock, version);
    if version > clock.newest() {
        reach(clock, version).await?;
    }
    Ok(version)
}

pub async fn admit_at_least(clock: &impl Clock, version: Version) -> Result<Version, Fault> {
    let version = resolved(clock, version);
    match version < clock.oldest() || version.0 <= 0 {
        true => Ok(clock.oldest()),
        false => admit_any_age(clock, version).await,
    }
}

pub fn still_kept(clock: &impl Clock, version: Version) -> Result<Version, Fault> {
    (version >= clock.oldest())
        .then_some(version)
        .ok_or(Fault::genuine(ErrorCode::TRANSACTION_TOO_OLD))
}

fn resolved(clock: &impl Clock, version: Version) -> Version {
    match version {
        LATEST => clock.newest().max(Version(1)),
        version => version,
    }
}

fn judge(clock: &impl Clock, wanted: Wanted) -> Result<Verdict, Fault> {
    let first = wanted
        .committed
        .map(|committed| {
            (committed < wanted.read)
                .then_some(committed)
                .ok_or_else(|| Fault::violated("a read follows the commit it depends on"))
        })
        .transpose()?;
    let (newest, oldest) = (clock.newest(), clock.oldest());
    let read = resolved(clock, wanted.read);
    let usable = match read.0 > 0 {
        true => still_kept(clock, read)?,
        false => Err(Fault::genuine(ErrorCode::TRANSACTION_TOO_OLD))?,
    };
    let needed = first.unwrap_or(usable);
    match (needed < oldest, needed <= newest, clock.pace()) {
        (true, _, _) => Ok(Verdict::Now(newest.min(usable))),
        (false, true, _) => Ok(Verdict::Now(needed)),
        (false, false, Pace::Behind) => Err(Fault::genuine(ErrorCode::PROCESS_BEHIND)),
        (false, false, Pace::Current) => Ok(Verdict::Once(needed)),
    }
}

fn report_wait(clock: &impl Clock) {
    if clock.host().uniform() < REPORTED_WAITS {
        clock
            .host()
            .report(Event::info(c"WaitForVersion1000x").by(Reporter::Nobody));
    }
}

async fn reach(clock: &impl Clock, version: Version) -> Result<(), Fault> {
    let reached = clock.reaching(version);
    let patience = clock
        .host()
        .pause(clock.patience(), Priority::DEFAULT_DELAY);
    match select(reached, patience).await {
        Either::Left((reached, _)) => reached,
        Either::Right((elapsed, _)) => {
            elapsed?;
            report_missing_version(clock, version);
            Err(Fault::genuine(ErrorCode::FUTURE_VERSION))
        }
    }
}

fn report_missing_version(clock: &impl Clock, version: Version) {
    if clock.host().uniform() < REPORTED_WAITS {
        let [first, second] = clock.server();
        clock.host().report(
            Event::new(Severity::Warning, clock.lateness())
                .by(Reporter::Entity([first, second]))
                .detail(c"Version", version.0)
                .detail(c"MyVersion", clock.newest().0)
                .detail(c"ServerID", format!("{first:016x}")),
        );
    }
}
