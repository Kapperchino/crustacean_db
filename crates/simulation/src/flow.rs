use std::{
    any::Any,
    ffi::c_void,
    future::Future,
    panic::{Location, PanicHookInfo, set_hook},
    pin::Pin,
    sync::Once,
    task::{Context, Poll, Waker},
};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_exported::exported;
use crustacean_runtime::{
    assertion::{Surroundings, guarded, install},
    fault::{Fault, Origin},
    host::Operation,
    tasks::{TaskId, unless_doomed},
};
use futures::{FutureExt, Stream, TryFutureExt};

use crate::memory::Items;

const UNEXPLAINED: &str = "a failed assertion without a message";

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
#[allow(dead_code)]
pub enum State {
    Pending,
    Ready,
    Failed,
    Never,
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct Outcome {
    value: u64,
    state: State,
    code: u16,
    injected: u16,
}

impl Outcome {
    pub const NEVER: Self = Self::in_state(State::Never);
    pub const NONE: Self = Self::in_state(State::Pending);

    const fn in_state(state: State) -> Self {
        Self {
            value: 0,
            state,
            code: 0,
            injected: 0,
        }
    }

    pub fn result(self) -> Result<u64, Fault> {
        match self.poll() {
            Poll::Ready(result) => result,
            Poll::Pending => Err(Fault::violated("the operation has an outcome")),
        }
    }

    pub fn finished(self) -> Result<(), Fault> {
        self.result().map(drop)
    }

    fn poll(self) -> Poll<Result<u64, Fault>> {
        match self.state {
            State::Pending | State::Never => Poll::Pending,
            State::Ready => Poll::Ready(Ok(self.value)),
            State::Failed => Poll::Ready(Err(Fault {
                code: ErrorCode(i32::from(self.code)),
                origin: match self.injected {
                    0 => Origin::Genuine,
                    _ => Origin::Injected,
                },
            })),
        }
    }
}

impl From<Fault> for Outcome {
    fn from(fault: Fault) -> Self {
        Self {
            code: fault.code.0 as u16,
            injected: match fault.origin {
                Origin::Genuine => 0,
                Origin::Injected => 1,
            },
            ..Self::in_state(State::Failed)
        }
    }
}

impl From<Result<(), Fault>> for Outcome {
    fn from(result: Result<(), Fault>) -> Self {
        Self::from(result.map(|()| 0))
    }
}

impl From<Result<u64, Fault>> for Outcome {
    fn from(result: Result<u64, Fault>) -> Self {
        result.map_or_else(Self::from, |value| Self {
            value,
            ..Self::in_state(State::Ready)
        })
    }
}

#[repr(C)]
pub struct RawOperation {
    opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_operation_outcome(operation: *mut RawOperation) -> Outcome;
    fn crustacean_operation_listen(operation: *mut RawOperation, waker: *mut c_void);
    fn crustacean_operation_rest(operation: *mut RawOperation);
    fn crustacean_operation_drop(operation: *mut RawOperation);
    fn crustacean_text_view(text: *mut c_void) -> Items<u8>;
    fn crustacean_text_drop(text: *mut c_void);
}

type Work = extern "C-unwind" fn(*mut c_void);

unsafe extern "C-unwind" {
    fn crustacean_attempt(work: Work, context: *mut c_void) -> Outcome;
    fn crustacean_note_failure(explanation: Items<u8>, file: Items<u8>, line: u32);
    fn crustacean_raise(outcome: Outcome) -> !;
}

static PREPARED: Once = Once::new();

pub fn contained<T>(work: impl FnOnce() -> T) -> T {
    PREPARED.call_once(|| {
        install(Surroundings {
            catcher: attempted,
            witness: note,
        });
        set_hook(Box::new(note_panic));
    });
    guarded(work).unwrap_or_else(raised)
}

pub fn raised<T>(fault: Fault) -> T {
    unsafe { crustacean_raise(Outcome::from(fault)) }
}

extern "C-unwind" fn enter(context: *mut c_void) {
    unsafe { (*context.cast::<&mut dyn FnMut()>())() };
}

fn attempted(mut work: &mut dyn FnMut()) -> Result<(), Fault> {
    let outcome = unsafe { crustacean_attempt(enter, (&raw mut work).cast()) };
    match outcome.poll() {
        Poll::Ready(Err(fault)) => Err(fault),
        Poll::Ready(Ok(_)) | Poll::Pending => Ok(()),
    }
}

fn note_panic(failure: &PanicHookInfo) {
    let explanation = failure.payload_as_str().unwrap_or(UNEXPLAINED);
    failure
        .location()
        .into_iter()
        .for_each(|place| note(explanation, place));
}

fn note(explanation: &str, place: &Location<'_>) {
    unsafe {
        crustacean_note_failure(
            Items::from(explanation.as_bytes()),
            Items::from(place.file().as_bytes()),
            place.line(),
        );
    }
}

pub struct FlowFuture {
    operation: *mut RawOperation,
    waker: Option<Waker>,
}

impl FlowFuture {
    pub unsafe fn new(operation: *mut RawOperation) -> Self {
        Self {
            operation,
            waker: None,
        }
    }

    pub fn rearm(&mut self) {
        self.waker = None;
    }
}

impl Future for FlowFuture {
    type Output = Result<u64, Fault>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let operation = self.operation;
        let polled = unless_doomed(|| unsafe { crustacean_operation_outcome(operation) }.poll());
        let waker = context.waker();
        let registered = self
            .waker
            .as_ref()
            .is_some_and(|known| known.will_wake(waker));
        if polled.is_pending() && !registered {
            let owned = Box::into_raw(Box::new(waker.clone()));
            unsafe { crustacean_operation_listen(self.operation, owned.cast()) };
            self.waker = Some(waker.clone());
        }
        polled
    }
}

impl Drop for FlowFuture {
    fn drop(&mut self) {
        unsafe { crustacean_operation_drop(self.operation) };
    }
}

pub struct FlowStream(FlowFuture);

impl FlowStream {
    pub unsafe fn new(operation: *mut RawOperation) -> Self {
        Self(unsafe { FlowFuture::new(operation) })
    }

    pub fn rest(&mut self) {
        self.0.waker = None;
        unsafe { crustacean_operation_rest(self.0.operation) };
    }
}

impl Stream for FlowStream {
    type Item = Result<u64, Fault>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let polled = self.0.poll_unpin(context);
        if polled.is_ready() {
            self.0.waker = None;
        }
        polled.map(Some)
    }
}

pub fn started(operation: *mut RawOperation) -> Operation<u64> {
    unsafe { FlowFuture::new(operation) }.boxed_local()
}

pub fn finished(operation: *mut RawOperation) -> Operation<()> {
    started(operation).map_ok(|_| ()).boxed_local()
}

pub fn fetched(operation: *mut RawOperation) -> Operation<Vec<u8>> {
    started(operation)
        .map_ok(|text| Text::received(text as *mut c_void).to_vec())
        .boxed_local()
}

pub fn sought(operation: *mut RawOperation) -> Operation<Option<Vec<u8>>> {
    started(operation)
        .map_ok(|text| (text != 0).then(|| Text::received(text as *mut c_void).to_vec()))
        .boxed_local()
}

impl Delivery for Bytes {
    fn deliver(self, completion: &RawCompletion) -> u64 {
        completion.copy_out(self.len(), [self.as_ref()].into_iter());
        0
    }
}

pub struct Text(*mut c_void);

impl Text {
    pub fn received(text: *mut c_void) -> Self {
        Self(text)
    }

    pub fn as_raw(&self) -> *mut c_void {
        self.0
    }

    pub fn view(&self) -> Items<u8> {
        unsafe { crustacean_text_view(self.0) }
    }

    pub unsafe fn unpacked<T>(&self) -> impl Iterator<Item = T> {
        unsafe { crustacean_text_view(self.0).unpacked() }
    }

    pub fn to_vec(&self) -> Vec<u8> {
        unsafe { crustacean_text_view(self.0).as_slice().to_vec() }
    }
}

impl Drop for Text {
    fn drop(&mut self) {
        unsafe { crustacean_text_drop(self.0) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_waker_wake(waker: *mut Waker) {
    unsafe { Box::from_raw(waker) }.wake();
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_waker_drop(waker: *mut Waker) {
    drop(unsafe { Box::from_raw(waker) });
}

pub struct Loan(Box<dyn Any>);

impl Loan {
    pub fn lend(lent: impl Any) -> *mut c_void {
        Box::into_raw(Box::new(Self(Box::new(lent)))).cast()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_loan_return(loan: *mut Loan) {
    let Loan(lent) = *unsafe { Box::from_raw(loan) };
    drop(lent);
}

#[exported]
pub extern "C-unwind" fn crustacean_task_cancel(task: u64) {
    TaskId(task).cancel();
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawCompletion {
    actor: *mut c_void,
    allocate: extern "C-unwind" fn(*mut c_void, usize) -> *mut u8,
    finish: extern "C-unwind" fn(*mut c_void, Outcome),
}

pub trait Delivery {
    fn deliver(self, completion: &RawCompletion) -> u64;
}

impl Delivery for () {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        0
    }
}

impl Delivery for u64 {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        self
    }
}

impl Delivery for i64 {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        self as u64
    }
}

impl RawCompletion {
    pub fn copy_out<'a>(&self, length: usize, slices: impl Iterator<Item = &'a [u8]>) {
        let start = (self.allocate)(self.actor, length);
        slices.fold(start, |target, slice| unsafe {
            target.copy_from_nonoverlapping(slice.as_ptr(), slice.len());
            target.add(slice.len())
        });
    }

    pub fn run<T: Delivery + 'static>(
        self,
        work: impl Future<Output = Result<T, Fault>> + 'static,
    ) -> u64 {
        let completion = Completion {
            raw: self,
            progress: Progress::Unfinished,
        };
        let TaskId(task) = TaskId::spawn(work, move |outcome| completion.finish(outcome));
        task
    }

    pub fn run_holding<T: Delivery + 'static, H: 'static>(
        self,
        work: impl Future<Output = Result<(T, H), Fault>> + 'static,
    ) -> u64 {
        let completion = Completion {
            raw: self,
            progress: Progress::Unfinished,
        };
        let TaskId(task) = TaskId::spawn(work, move |outcome| {
            let (outcome, _held) = match outcome {
                Ok((value, held)) => (Ok(value), Some(held)),
                Err(fault) => (Err(fault), None),
            };
            completion.finish(outcome);
        });
        task
    }
}

#[derive(Clone, Copy)]
enum Progress {
    Unfinished,
    Finished,
}

struct Completion {
    raw: RawCompletion,
    progress: Progress,
}

impl Completion {
    fn finish<T: Delivery>(mut self, outcome: Result<T, Fault>) {
        let outcome = Outcome::from(outcome.map(|value| value.deliver(&self.raw)));
        self.progress = Progress::Finished;
        (self.raw.finish)(self.raw.actor, outcome);
    }
}

impl Drop for Completion {
    fn drop(&mut self) {
        match self.progress {
            Progress::Finished => {}
            Progress::Unfinished => {
                (self.raw.finish)(self.raw.actor, Outcome::from(Fault::CANCELLED));
            }
        }
    }
}
