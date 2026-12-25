use std::ffi::c_void;

use crustacean_cluster_controller::regent::{
    Audience, Petition, Reading, Subject, Throne, Whereabouts,
};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::TryFutureExt;

use crate::{
    flow::{Outcome, RawOperation, finished, started},
    memory::{Collector, Span, collected, flagged},
};

pub type RawThrone = c_void;

unsafe extern "C-unwind" {
    fn crustacean_throne_drop(throne: *mut RawThrone);
    fn crustacean_throne_activation(throne: *mut RawThrone) -> *mut RawOperation;
    fn crustacean_throne_ascend(throne: *mut RawThrone) -> Outcome;
    fn crustacean_throne_version_request(throne: *mut RawThrone) -> *mut RawOperation;
    fn crustacean_throne_epoch_end(throne: *mut RawThrone) -> i64;
    fn crustacean_throne_answer(throne: *mut RawThrone, granted: i32);
    fn crustacean_throne_commit_request(throne: *mut RawThrone) -> *mut RawOperation;
    fn crustacean_throne_receive(throne: *mut RawThrone, reads: Collector<Span>) -> i64;
    fn crustacean_throne_mutations(throne: *mut RawThrone) -> usize;
    fn crustacean_throne_involves(throne: *mut RawThrone, mutation: usize) -> i32;
    fn crustacean_throne_declare(throne: *mut RawThrone);
    fn crustacean_throne_location_request(
        throne: *mut RawThrone,
        whereabouts: Whereabouts,
    ) -> *mut RawOperation;
    fn crustacean_throne_ignore_location(throne: *mut RawThrone, whereabouts: Whereabouts);
    fn crustacean_throne_failure(throne: *mut RawThrone) -> *mut RawOperation;
}

pub struct FlowThrone(*mut RawThrone);

impl From<*mut RawThrone> for FlowThrone {
    fn from(throne: *mut RawThrone) -> Self {
        Self(throne)
    }
}

impl Drop for FlowThrone {
    fn drop(&mut self) {
        unsafe { crustacean_throne_drop(self.0) };
    }
}

impl Throne for FlowThrone {
    fn activation(&self) -> Operation<()> {
        finished(unsafe { crustacean_throne_activation(self.0) })
    }

    fn ascend(&self) -> Result<(), Fault> {
        unsafe { crustacean_throne_ascend(self.0) }.finished()
    }

    fn version_request(&self) -> Operation<Reading> {
        let request = started(unsafe { crustacean_throne_version_request(self.0) });
        Box::pin(request.map_ok(|tentative| match tentative {
            0 => Reading::Strict,
            _ => Reading::Tentative,
        }))
    }

    fn epoch_end(&self) -> Version {
        Version(unsafe { crustacean_throne_epoch_end(self.0) })
    }

    fn answer_version(&self, audience: Audience) {
        let granted = match audience {
            Audience::Withheld => 0,
            Audience::Granted => 1,
        };
        unsafe { crustacean_throne_answer(self.0, granted) };
    }

    fn commit_request(&self) -> Operation<()> {
        finished(unsafe { crustacean_throne_commit_request(self.0) })
    }

    fn petition(&self) -> Option<Petition> {
        let mut snapshot = Version(0);
        let reads: Vec<Read> = collected(|reads| {
            snapshot = Version(unsafe { crustacean_throne_receive(self.0, reads) });
        });
        let reads: Vec<_> = reads.into_iter().map(|Read(range)| range).collect();
        let mutations = unsafe { crustacean_throne_mutations(self.0) };
        Petition::new(mutations, snapshot, self.epoch_end(), &reads)
    }

    fn subject(&self, mutation: usize) -> Subject {
        let involved = unsafe { crustacean_throne_involves(self.0, mutation) };
        flagged(involved, Subject::Configuration, Subject::Other)
    }

    fn declare(&self) {
        unsafe { crustacean_throne_declare(self.0) };
    }

    fn location_request(&self, whereabouts: Whereabouts) -> Operation<()> {
        finished(unsafe { crustacean_throne_location_request(self.0, whereabouts) })
    }

    fn ignore_location(&self, whereabouts: Whereabouts) {
        unsafe { crustacean_throne_ignore_location(self.0, whereabouts) };
    }

    fn failure(&self) -> Operation<()> {
        finished(unsafe { crustacean_throne_failure(self.0) })
    }
}

struct Read(KeyRange);

impl From<Span> for Read {
    fn from(read: Span) -> Self {
        Self(unsafe { read.to_range() })
    }
}
