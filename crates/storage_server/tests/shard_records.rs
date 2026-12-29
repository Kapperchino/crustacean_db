use std::cell::{Cell, RefCell};

use crustacean_storage_server::{
    sample_update::{
        Before, Clearance, Restoration, SampledKey, SampledRange, note_clear, note_set,
    },
    shard_state::{Description, Mention, Neighbour, ShardState, Tenure, Union},
};

#[test]
fn a_move_is_named_only_while_it_goes_on() {
    let described = |tenure: Tenure| {
        let Description { state, movement } = tenure.describe();
        (state, movement == Mention::Named)
    };
    assert_eq!(
        described(Tenure::Unassigned),
        (ShardState::NotAssigned, false)
    );
    assert_eq!(described(Tenure::Adding), (ShardState::Adding, false));
    assert_eq!(described(Tenure::MovingIn), (ShardState::MovingIn, true));
    assert_eq!(
        described(Tenure::MovedButUnread),
        (ShardState::ReadWritePending, false)
    );
    assert_eq!(described(Tenure::MovedIn), (ShardState::ReadWrite, false));
}

#[test]
fn neighbours_unite_when_they_are_alike_and_settled() {
    let shard = Neighbour {
        tenure: Tenure::Readable,
        shard: 1,
        desired_shard: 2,
        version: 10,
    };
    let with = |tenure| Neighbour { tenure, ..shard };
    assert_eq!(
        shard.union(Neighbour {
            version: 20,
            ..shard
        }),
        Union::Possible
    );
    assert_eq!(
        with(Tenure::Unassigned).union(with(Tenure::Unassigned)),
        Union::Possible
    );
    [
        with(Tenure::Unassigned),
        with(Tenure::MovedIn),
        Neighbour { shard: 3, ..shard },
        Neighbour {
            version: -1,
            ..shard
        },
    ]
    .iter()
    .for_each(|other| assert_eq!(shard.union(*other), Union::Impossible));
    assert_eq!(
        with(Tenure::Adding).union(with(Tenure::Adding)),
        Union::Impossible
    );
}

struct Sample {
    before: Before,
    after: Before,
    restoration: Restoration,
    clearance: Clearance,
    bytes: i64,
    notes: RefCell<Vec<String>>,
    asked: Cell<u32>,
}

impl Sample {
    fn new(before: Before, after: Before) -> Self {
        Self {
            before,
            after,
            restoration: Restoration::Finished,
            clearance: Clearance::Noted,
            bytes: 0,
            notes: RefCell::default(),
            asked: Cell::default(),
        }
    }

    fn note(&self, note: impl Into<String>) {
        self.notes.borrow_mut().push(note.into());
    }

    fn cleared(&self) -> Clearance {
        self.asked.set(self.asked.get() + 1);
        self.clearance
    }
}

impl SampledKey for Sample {
    fn weigh(&self) -> Before {
        self.after
    }
    fn exchange(&self, _: Before) -> Before {
        self.before
    }
    fn restoration(&self) -> Restoration {
        self.restoration
    }
    fn note_clearance(&self) -> Clearance {
        self.cleared()
    }
    fn store(&self, size: i64) {
        self.note(format!("store {size}"));
    }
    fn erase(&self) {
        self.note("erase");
    }
    fn notify(&self, delta: i64) {
        self.note(format!("notify {delta}"));
    }
}

fn set(sample: Sample) -> Vec<String> {
    note_set(&sample);
    sample.notes.take()
}

#[test]
fn a_set_key_is_stored_when_it_is_sampled() {
    use Before::{Sampled, Unsampled};
    assert_eq!(
        set(Sample::new(Unsampled, Sampled(5))),
        ["store 5", "notify 5"]
    );
    assert_eq!(set(Sample::new(Sampled(5), Sampled(5))), ["store 5"]);
    assert_eq!(
        set(Sample::new(Sampled(5), Unsampled)),
        ["erase", "notify -5"]
    );
    assert!(set(Sample::new(Unsampled, Unsampled)).is_empty());
    let pending = Sample {
        restoration: Restoration::Pending,
        ..Sample::new(Unsampled, Unsampled)
    };
    assert_eq!(set(pending), ["erase"]);
}

impl SampledRange for Sample {
    fn notify_watchers(&self) {
        self.note("watchers");
    }
    fn sampled_bytes(&self) -> i64 {
        self.bytes
    }
    fn restoration(&self) -> Restoration {
        self.restoration
    }
    fn note_clearance(&self) -> Clearance {
        self.cleared()
    }
    fn forget(&self) {
        self.note("forget");
    }
    fn erase(&self) {
        self.note("erase");
    }
}

#[test]
fn a_cleared_range_is_erased_when_the_disk_may_hold_samples() {
    let cleared = |restoration, clearance, bytes| {
        let sample = Sample {
            restoration,
            clearance,
            bytes,
            ..Sample::new(Before::Unsampled, Before::Unsampled)
        };
        note_clear(&sample);
        (sample.notes.take().len(), sample.asked.get())
    };
    assert_eq!(cleared(Restoration::Finished, Clearance::Noted, 0), (1, 0));
    assert_eq!(cleared(Restoration::Finished, Clearance::Noted, 9), (3, 0));
    assert_eq!(cleared(Restoration::Pending, Clearance::Noted, 0), (3, 1));
    assert_eq!(
        cleared(Restoration::Pending, Clearance::AlreadyNoted, 0),
        (1, 1)
    );
}
