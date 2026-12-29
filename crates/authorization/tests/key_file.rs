use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    ops::Range,
};

use crustacean_authorization::key_file::{Extent, Files, KeyFile, Written, keep_fresh};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, pending, ready},
};

#[derive(Clone, Copy)]
struct Machine;

impl Host for Machine {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }
    fn spawn(&self, _task: LocalBoxFuture<'static, ()>) {}
    fn now(&self) -> f64 {
        0.0
    }
    fn priority(&self) -> Priority {
        Priority(0)
    }
    fn set_priority(&self, _priority: Priority) {}
    fn pause(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }
    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
    }
    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        None
    }
    fn breathe(&self) -> Option<Operation<()>> {
        None
    }
    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        false
    }
    fn scrutinizes(&self) -> bool {
        false
    }
    fn uniform(&self) -> f64 {
        0.5
    }
    fn between(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn skewed(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn report(&self, _event: Event) {}
}

type Look = Result<i64, ErrorCode>;

struct Shown<'a> {
    log: &'static RefCell<Vec<String>>,
    absent: Cell<u32>,
    looks: RefCell<VecDeque<Look>>,
    extents: RefCell<VecDeque<Extent>>,
    adoption: &'a dyn Fn() -> Result<(), Fault>,
}

impl Shown<'_> {
    fn note(&self, entry: impl Into<String>) {
        self.log.borrow_mut().push(entry.into());
    }
}

impl KeyFile for Shown<'static> {
    type Host = Machine;

    fn host(&self) -> &Machine {
        &Machine
    }
    fn files(&self) -> Files {
        match self.absent.replace(self.absent.get().saturating_sub(1)) {
            0 => Files::Reachable,
            _ => Files::Missing,
        }
    }
    fn interval(&self) -> f64 {
        30.0
    }
    fn written(&self) -> Operation<Written> {
        match self.looks.borrow_mut().pop_front() {
            Some(Ok(written)) => ready(Ok(Written(written))).boxed_local(),
            Some(Err(code)) => ready(Err(Fault::genuine(code))).boxed_local(),
            None => pending().boxed_local(),
        }
    }
    fn report_lost(&self) {
        self.note("lost");
    }
    fn extent(&self) -> Operation<Extent> {
        let extent = self.extents.borrow_mut().pop_front();
        ready(Ok(extent.unwrap_or(Extent::Fitting(9)))).boxed_local()
    }
    fn report_empty(&self) {
        self.note("empty");
    }
    fn adopt(&self, size: usize) -> Operation<()> {
        self.note(format!("adopt {size}"));
        ready((self.adoption)()).boxed_local()
    }
    fn report_failure(&self, fault: &Fault, count: u32) {
        self.note(format!("failure {} {count}", fault.code.0));
    }
}

fn kept(
    looks: &[Look],
    extents: &[Extent],
    adoption: &'static dyn Fn() -> Result<(), Fault>,
) -> (Option<ErrorCode>, Vec<String>) {
    let log: &'static RefCell<Vec<String>> = Box::leak(Box::default());
    let file = Shown {
        log,
        absent: Cell::new(2),
        looks: RefCell::new(looks.iter().copied().collect()),
        extents: RefCell::new(extents.iter().copied().collect()),
        adoption,
    };
    let ended = keep_fresh(file).now_or_never();
    let ended = ended.map(|outcome| match outcome {
        Err(fault) => fault.code,
        Ok(never) => match never {},
    });
    (ended, log.take())
}

const SOUND: &dyn Fn() -> Result<(), Fault> = &|| Ok(());
const UNSOUND: &dyn Fn() -> Result<(), Fault> = &|| Err(Fault::genuine(ErrorCode::IO_ERROR));

#[test]
fn only_a_rewritten_file_is_read_again() {
    let (ended, log) = kept(&[Ok(5), Ok(5), Ok(6), Ok(6), Ok(4)], &[], SOUND);
    assert_eq!(ended, None);
    assert_eq!(log, ["adopt 9", "adopt 9"]);
}

#[test]
fn a_file_found_again_is_read_even_when_unchanged() {
    let lost = Err(ErrorCode::IO_ERROR);
    let (_, log) = kept(&[Ok(5), lost, lost, Ok(5), Ok(5)], &[], SOUND);
    assert_eq!(log, ["lost", "lost", "adopt 9"]);
    let (_, log) = kept(&[lost, Ok(5)], &[], SOUND);
    assert_eq!(log, ["lost", "adopt 9"]);
}

#[test]
fn failures_are_counted_until_a_file_is_adopted() {
    let looks = [Ok(1), Ok(2), Ok(3), Ok(4), Ok(5)];
    let extents = [Extent::TooLarge, Extent::Empty, Extent::TooLarge];
    let (_, log) = kept(&looks, &extents, SOUND);
    let too_large = ErrorCode::FILE_TOO_LARGE.0;
    assert_eq!(
        log,
        [
            format!("failure {too_large} 1"),
            "empty".into(),
            format!("failure {too_large} 2"),
            "adopt 9".into(),
        ]
    );
    let (_, log) = kept(&looks[..3], &[], UNSOUND);
    let failed = ErrorCode::IO_ERROR.0;
    assert_eq!(log[1], format!("failure {failed} 1"));
    assert_eq!(log[3], format!("failure {failed} 2"));
}

#[test]
fn an_unexpected_error_ends_the_watch() {
    let code = ErrorCode::OPERATION_FAILED;
    let (ended, log) = kept(&[Ok(1), Err(code)], &[], SOUND);
    assert_eq!((ended, log.len()), (Some(code), 0));
}

#[test]
fn an_extent_tells_whether_a_file_can_be_read() {
    let extents = [-1, 0, 1, 10, 11].map(|size| Extent::new(size, 10));
    assert_eq!(
        extents,
        [
            Extent::Empty,
            Extent::Empty,
            Extent::Fitting(1),
            Extent::Fitting(10),
            Extent::TooLarge
        ]
    );
}
