#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Before {
    Unsampled,
    Sampled(i64),
}

impl Before {
    fn size(self) -> i64 {
        match self {
            Self::Unsampled => 0,
            Self::Sampled(size) => size,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Restoration {
    Finished,
    Pending,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Clearance {
    AlreadyNoted,
    Noted,
}

pub trait SampledKey {
    fn weigh(&self) -> Before;
    fn exchange(&self, size: Before) -> Before;
    fn restoration(&self) -> Restoration;
    fn note_clearance(&self) -> Clearance;
    fn store(&self, size: i64);
    fn erase(&self);
    fn notify(&self, delta: i64);
}

pub trait SampledRange: 'static {
    fn notify_watchers(&self);
    fn sampled_bytes(&self) -> i64;
    fn restoration(&self) -> Restoration;
    fn note_clearance(&self) -> Clearance;
    fn forget(&self);
    fn erase(&self);
}

fn is_unrestored(restoration: Restoration, note: impl FnOnce() -> Clearance) -> bool {
    match restoration {
        Restoration::Finished => false,
        Restoration::Pending => note() == Clearance::Noted,
    }
}

pub fn note_set(key: &impl SampledKey) {
    let after = key.weigh();
    let before = key.exchange(after);
    match after {
        Before::Sampled(size) => key.store(size),
        Before::Unsampled => {
            let unrestored = is_unrestored(key.restoration(), || key.note_clearance());
            if unrestored || before != Before::Unsampled {
                key.erase();
            }
        }
    }
    let delta = after.size() - before.size();
    if delta != 0 {
        key.notify(delta);
    }
}

pub fn note_clear(range: &impl SampledRange) {
    range.notify_watchers();
    let sampled = range.sampled_bytes() > 0;
    let unrestored = is_unrestored(range.restoration(), || range.note_clearance());
    if sampled || unrestored {
        range.forget();
        range.erase();
    }
}
