use std::{ffi::c_void, ptr::NonNull};

use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_log::commit::{Commit, Committer, Moment, Novelty, Submission};
use crustacean_runtime::fault::Fault;

use crate::{flow::RawCompletion, log::Era, memory::Items, queue::shared};

#[repr(C)]
pub struct RawSubmission {
    previous: i64,
    version: i64,
    known_committed: i64,
    least_known_committed: i64,
}

impl From<RawSubmission> for Submission {
    fn from(raw: RawSubmission) -> Self {
        Self {
            previous: Version(raw.previous),
            version: Version(raw.version),
            known_committed: Version(raw.known_committed),
            least_known_committed: Version(raw.least_known_committed),
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_committer_messages(committer: *mut c_void) -> Items<u8>;
    fn crustacean_committer_witness(committer: *mut c_void, moment: Moment);
    fn crustacean_committer_answer(committer: *mut c_void, known_committed: i64, novelty: Novelty);
    fn crustacean_committer_refuse(committer: *mut c_void, code: i32);
    fn crustacean_committer_destroy(committer: *mut c_void);
}

struct FlowCommitter(NonNull<c_void>);

impl Drop for FlowCommitter {
    fn drop(&mut self) {
        unsafe { crustacean_committer_destroy(self.0.as_ptr()) };
    }
}

impl Committer for FlowCommitter {
    fn messages(&self) -> Bytes {
        unsafe { crustacean_committer_messages(self.0.as_ptr()).to_bytes() }
    }

    fn witness(&self, moment: Moment) {
        unsafe { crustacean_committer_witness(self.0.as_ptr(), moment) };
    }

    fn answer(self: Box<Self>, known_committed: Version, novelty: Novelty) {
        unsafe { crustacean_committer_answer(self.0.as_ptr(), known_committed.0, novelty) };
    }

    fn refuse(self: Box<Self>, fault: Fault) {
        unsafe { crustacean_committer_refuse(self.0.as_ptr(), fault.code.0) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_generation_commit(
    era: *const Era,
    submission: RawSubmission,
    committer: NonNull<c_void>,
    completion: RawCompletion,
) -> u64 {
    let commit = Commit {
        generation: unsafe { shared(era) },
        submission: Submission::from(submission),
        committer: Box::new(FlowCommitter(committer)),
    };
    completion.run(commit.run())
}
