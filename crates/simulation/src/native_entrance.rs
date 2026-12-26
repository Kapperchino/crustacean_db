use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    mutation::{OffsetWidth, StampTemplate},
    version::{Version, Versionstamp},
};
use crustacean_exported::exported;
use crustacean_native_client::{
    admission::Atomic,
    debriefing::{Debriefed, Ending, LongRun, Statement, debrief},
    entrance::{
        Answer, Caller, Claim, Isolation, KeyErrand, OwnWrites, RangeErrand, Sizes, Stage, Verdict,
    },
    own_wishes::replayed,
};
use crustacean_read_your_writes::conflicts::Conflicts;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};

use crate::{
    desk::{RawDesk, Seat},
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Items, Span},
    native_admission::RawWriter,
    read_your_writes::{RawQuery, RawRow},
};

#[repr(C)]
pub struct RawCaller {
    stage: Stage,
    own_writes: OwnWrites,
    claim: Claim,
    writer: RawWriter,
    end_of_reads: Items<u8>,
    sizes: Sizes,
}

impl RawCaller {
    unsafe fn to_caller(&self) -> Caller<'_> {
        Caller {
            stage: self.stage,
            own_writes: self.own_writes,
            claim: self.claim,
            writer: unsafe { self.writer.to_writer() },
            end_of_reads: unsafe { self.end_of_reads.as_slice() },
            sizes: self.sizes,
        }
    }
}

#[derive(Clone, Copy)]
#[repr(i32)]
pub enum RawAnswer {
    Proceed,
    ProceedWithin,
    Nothing,
    Exhausted,
    Inverted,
    SpecialKeys,
    Legacy,
    UsedDuringCommit,
    AlreadyReset,
    Refused,
    Impossible,
}

#[repr(C)]
pub struct RawVerdict {
    answer: RawAnswer,
    detail: i32,
    weight: i64,
    begin: usize,
    end: usize,
}

impl From<Verdict> for RawVerdict {
    fn from(verdict: Verdict) -> Self {
        let plain = |answer| Self {
            answer,
            detail: 0,
            weight: verdict.weight,
            begin: 0,
            end: 0,
        };
        let detailed = |answer, detail| Self {
            detail,
            ..plain(answer)
        };
        match verdict.answer {
            Answer::Proceed => plain(RawAnswer::Proceed),
            Answer::ProceedWithin { begin, end } => Self {
                begin,
                end,
                ..plain(RawAnswer::ProceedWithin)
            },
            Answer::Nothing => plain(RawAnswer::Nothing),
            Answer::Exhausted => plain(RawAnswer::Exhausted),
            Answer::Inverted => plain(RawAnswer::Inverted),
            Answer::SpecialKeys => plain(RawAnswer::SpecialKeys),
            Answer::Legacy(legacy) => detailed(RawAnswer::Legacy, legacy as i32),
            Answer::UsedDuringCommit => plain(RawAnswer::UsedDuringCommit),
            Answer::AlreadyReset => plain(RawAnswer::AlreadyReset),
            Answer::Refused(ErrorCode(code)) => detailed(RawAnswer::Refused, code),
            Answer::Impossible(ErrorCode(code)) => detailed(RawAnswer::Impossible, code),
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_caller_reads(caller: &RawCaller) -> RawVerdict {
    unsafe { caller.to_caller() }.call().into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_caller_notes(caller: &RawCaller) -> RawVerdict {
    unsafe { caller.to_caller() }.note().into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_caller_key(
    caller: &RawCaller,
    errand: KeyErrand,
    key: Items<u8>,
) -> RawVerdict {
    let (caller, key) = unsafe { (caller.to_caller(), key.as_slice()) };
    caller.key(errand, key).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_caller_range(
    caller: &RawCaller,
    errand: RangeErrand,
    span: Span,
) -> RawVerdict {
    let (caller, (begin, end)) = unsafe { (caller.to_caller(), span.as_slices()) };
    caller.range(errand, begin, end).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_caller_scan(
    caller: &RawCaller,
    query: &RawQuery,
) -> RawVerdict {
    let (caller, scan) = unsafe { (caller.to_caller(), query.as_scan()) };
    caller.scan(&scan).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_caller_scan_mapped(
    caller: &RawCaller,
    query: &RawQuery,
    isolation: Isolation,
) -> RawVerdict {
    let (caller, scan) = unsafe { (caller.to_caller(), query.as_scan()) };
    caller.scan_mapped(&scan, isolation).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_caller_set(
    caller: &RawCaller,
    key: Items<u8>,
    value: Items<u8>,
) -> RawVerdict {
    let (key, value) = unsafe { (key.as_slice(), value.as_slice()) };
    unsafe { caller.to_caller() }.set(key, value).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_caller_change(
    caller: &RawCaller,
    operation: u32,
    key: Items<u8>,
    operand: Items<u8>,
    atomic: *mut Atomic,
) -> RawVerdict {
    let (key, operand) = unsafe { (key.as_slice(), operand.as_slice()) };
    let changed = unsafe { caller.to_caller() }.change(operation, key, operand);
    changed
        .map(|change| {
            unsafe { atomic.write(change.atomic) };
            Verdict {
                answer: Answer::Proceed,
                weight: change.weight,
            }
        })
        .unwrap_or_else(Verdict::from)
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_conflicts_listed(
    ranges: Items<Span>,
    within: Span,
    collector: Collector<RawRow>,
) {
    let ranges = unsafe { ranges.as_slice() };
    let conflicts: Conflicts = ranges
        .iter()
        .map(|range| unsafe { range.to_range() })
        .collect();
    let stretches = conflicts.stretches(&unsafe { within.to_range() });
    collector.extend(stretches.iter().map(RawRow::from));
}

#[repr(C)]
pub struct RawStamped {
    possible: Span,
    lowest: Items<u8>,
}

fn template(key: &Items<u8>) -> Result<StampTemplate, ErrorCode> {
    StampTemplate::parse(&unsafe { key.to_bytes() }, OffsetWidth::FourBytes)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_stamped_key_foreseen(
    key: Items<u8>,
    floor: i64,
    end: Items<u8>,
    collector: Collector<RawStamped>,
) -> Outcome {
    let (floor, end) = (Version(floor), unsafe { end.to_bytes() });
    let foreseen = template(&key).and_then(|template| {
        let possible = template.possible_keys(floor)?;
        let end = possible.end().min(&end).clone();
        let possible = KeyRange::new(possible.begin().clone(), end)?;
        Ok((possible, template.placeholder(floor)))
    });
    foreseen
        .map(|(possible, lowest)| {
            collector.extend([RawStamped {
                possible: Span::from(&possible),
                lowest: Items::from(lowest.as_ref()),
            }]);
        })
        .map_err(Fault::genuine)
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_stamped_key_settled(
    key: Items<u8>,
    stamp: Items<u8>,
    collector: Collector<Items<u8>>,
) -> Outcome {
    let stamp = unsafe { stamp.as_slice() };
    let filled = Versionstamp::try_from(stamp)
        .and_then(|stamp| template(&key).map(|template| template.fill(stamp)));
    filled
        .map(|key| collector.extend([Items::from(key.as_ref())]))
        .map_err(Fault::genuine)
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_own_options_replayed(
    options: Items<i32>,
    collector: Collector<usize>,
) {
    collector.extend(replayed(unsafe { options.as_slice() }));
}

#[derive(Clone, Copy)]
#[repr(i32)]
pub enum RawEnding {
    Committed,
    Failed,
    Untried,
}

unsafe extern "C-unwind" {
    fn crustacean_debriefed_drop(desk: *mut RawDesk);
    fn crustacean_debriefed_attempt(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_debriefed_publish(
        desk: *mut RawDesk,
        ending: RawEnding,
        label: Items<u8>,
        fault: Outcome,
    );
}

#[derive(Clone)]
struct FlowDebriefed(Seat);

impl Hosted for FlowDebriefed {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Debriefed for FlowDebriefed {
    fn attempt(&self) -> Option<Operation<()>> {
        let attempt = unsafe { crustacean_debriefed_attempt(self.0.raw()) };
        (!attempt.is_null()).then(|| finished(attempt))
    }

    fn publish(&self, ending: Ending) {
        let (kind, fault) = match ending {
            Ending::Committed => (RawEnding::Committed, Fault::genuine(ErrorCode::SUCCESS)),
            Ending::Failed(fault) => (RawEnding::Failed, fault),
            Ending::Untried => (RawEnding::Untried, Fault::genuine(ErrorCode::SUCCESS)),
        };
        let label = Items::from(ending.label().as_bytes());
        unsafe { crustacean_debriefed_publish(self.0.raw(), kind, label, fault.into()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_debriefed_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    let desk = FlowDebriefed(Seat::taken(desk, crustacean_debriefed_drop));
    completion.run(debrief(desk))
}

fn spoken(text: &Items<u8>) -> Option<String> {
    unsafe { text.as_label() }.map(|text| String::from_utf8_lossy(text).into_owned())
}

#[repr(C)]
pub struct RawStatement {
    label: Items<u8>,
    error: Items<u8>,
    message: Items<u8>,
    read_version: i64,
    commit_version: i64,
    ending: RawEnding,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_debriefed_line(
    statement: &RawStatement,
    collector: Collector<Items<u8>>,
) {
    let label = spoken(&statement.label).unwrap_or_default();
    let error = spoken(&statement.error);
    let commit_version = match statement.ending {
        RawEnding::Committed => Some(statement.commit_version),
        RawEnding::Failed | RawEnding::Untried => None,
    };
    let message = spoken(&statement.message).unwrap_or_default();
    let line = Statement {
        label: &label,
        read_version: statement.read_version,
        commit_version,
        error: error.as_deref(),
    }
    .line(&message);
    collector.extend([Items::from(line.as_bytes())]);
}

#[repr(C)]
pub struct RawLongRun {
    silence: f64,
    elapsed: f64,
    retries: i32,
    name: Items<u8>,
    failure: Items<u8>,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_long_run_warning(
    run: &RawLongRun,
    collector: Collector<Items<u8>>,
) {
    let failure = spoken(&run.failure);
    let warning = LongRun {
        silence: run.silence,
        elapsed: run.elapsed,
        retries: run.retries,
        name: unsafe { run.name.as_slice() },
        failure: failure.as_deref(),
    }
    .warning();
    collector.extend(warning.iter().map(|text| Items::from(text.as_bytes())));
}
