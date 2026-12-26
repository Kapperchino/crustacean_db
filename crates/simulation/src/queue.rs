use std::rc::Rc;

use crustacean_storage::{
    checksum::Checksum,
    excerpt::{Excerpt, Extent, Verification},
    location::Location,
    queue::{DiskQueue, Recovery},
    ring::{Disposal, Health, Paths, Tuning},
};

use crustacean_exported::exported;
use crustacean_runtime::host::Host;

use crate::{
    flow::{Delivery, Outcome, RawCompletion},
    host::FlowHost,
    memory::Items,
};

pub type Queue = DiskQueue<FlowHost>;

#[repr(C)]
pub struct RawPromise {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawFuture {
    opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_promise_settle(promise: *mut RawPromise, outcome: Outcome);
    fn crustacean_future_release(future: *mut RawFuture);
}

struct ErrorWatch(*mut RawFuture);

impl Drop for ErrorWatch {
    fn drop(&mut self) {
        unsafe { crustacean_future_release(self.0) };
    }
}

#[repr(C)]
pub struct Options {
    stem: Items<u8>,
    extension: Items<u8>,
    id: [u64; 2],
    extension_bytes: i64,
    shrink_bytes: i64,
    longest_truncate: i64,
    hard_limit: i64,
    removal_step: i64,
    alarming_size: i64,
    removal_interval: f64,
    version: u16,
}

impl Options {
    fn tuning(&self) -> Tuning {
        Tuning {
            extension: self.extension_bytes,
            shrinkage: self.shrink_bytes,
            longest_truncate: self.longest_truncate,
            hard_limit: self.hard_limit,
            removal_step: self.removal_step,
            removal_interval: self.removal_interval,
            alarming_size: Some(self.alarming_size).filter(|limit| *limit > 0),
        }
    }

    unsafe fn paths(&self) -> Paths {
        let text =
            |items: &Items<u8>| String::from_utf8_lossy(unsafe { items.as_slice() }).into_owned();
        Paths {
            stem: text(&self.stem),
            extension: text(&self.extension),
        }
    }
}

impl Delivery for Recovery {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        match self {
            Self::Underway => 0,
            Self::Complete => 1,
        }
    }
}

impl Delivery for Vec<u8> {
    fn deliver(self, completion: &RawCompletion) -> u64 {
        completion.copy_out(self.len(), std::iter::once(self.as_slice()));
        0
    }
}

impl Delivery for Excerpt {
    fn deliver(self, completion: &RawCompletion) -> u64 {
        completion.copy_out(self.length(), self.slices());
        0
    }
}

pub unsafe fn shared<T>(handle: *const T) -> Rc<T> {
    unsafe {
        Rc::increment_strong_count(handle);
        Rc::from_raw(handle)
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_queue_open(
    options: Options,
    failed: *mut RawPromise,
    stopped: *mut RawPromise,
    watch: *mut RawFuture,
) -> *const Queue {
    let host = FlowHost { id: options.id };
    let checksum = Checksum::from_code(options.version).expect("the page format is known");
    let queue = DiskQueue::new(
        host.clone(),
        unsafe { options.paths() },
        checksum,
        options.tuning(),
    );
    let (health, closed) = (queue.health(), queue.stopped());
    let watch = Rc::new(ErrorWatch(watch));
    let watched = watch.clone();
    host.spawn(Box::pin(async move {
        let outcome = match health.await {
            Ok(Health::Failed(fault)) | Err(fault) => Outcome::from(fault),
            Ok(Health::Retired) => Outcome::NEVER,
        };
        unsafe { crustacean_promise_settle(failed, outcome) };
        drop(watched);
    }));
    host.spawn(Box::pin(async move {
        let outcome = Outcome::from(closed.await.map(|()| 0));
        unsafe { crustacean_promise_settle(stopped, outcome) };
        drop(watch);
    }));
    Rc::into_raw(queue)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_queue_close(queue: *const Queue, destroy: i32) {
    let queue = unsafe { Rc::from_raw(queue) };
    queue.close(match destroy {
        0 => Disposal::Keep,
        _ => Disposal::Delete,
    });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_queue_initialize(
    queue: *const Queue,
    recover_at: i64,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { shared(queue) }.initialize(Location(recover_at)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_queue_read_next(
    queue: *const Queue,
    bytes: usize,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { shared(queue) }.read_next(bytes))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_queue_read(
    queue: *const Queue,
    start: i64,
    end: i64,
    check_hashes: i32,
    completion: RawCompletion,
) -> u64 {
    let extent = Extent {
        start: Location(start),
        end: Location(end),
    };
    let verification = match check_hashes {
        0 => Verification::LengthsOnly,
        _ => Verification::Full,
    };
    completion.run(unsafe { shared(queue) }.read(extent, verification))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_queue_commit(
    queue: *const Queue,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { shared(queue) }.commit())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_queue_push(
    queue: *const Queue,
    contents: Items<u8>,
) -> i64 {
    unsafe { shared(queue).push(contents.as_slice()) }.0
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_queue_pop(queue: *const Queue, to: i64) {
    unsafe { shared(queue) }.pop(Location(to));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_queue_next_read(queue: *const Queue) -> i64 {
    unsafe { shared(queue) }.next_read().0
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_queue_next_push(queue: *const Queue) -> i64 {
    unsafe { shared(queue) }.next_push().0
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_queue_commit_overhead(queue: *const Queue) -> i64 {
    unsafe { shared(queue) }.commit_overhead() as i64
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_queue_stored(queue: *const Queue) -> i64 {
    unsafe { shared(queue) }.stored()
}
