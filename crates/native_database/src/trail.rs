use std::ffi::CStr;

use crustacean_runtime::{event::Event, host::Host};
use crustacean_wire::{interface::common::ReadOptions, uid::Uid};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Trail(pub Option<Uid>);

pub const TRANSACTION: &CStr = c"TransactionDebug";
pub const COMMIT: &CStr = c"CommitDebug";
pub const VALUE: &CStr = c"GetValueDebug";
pub const KEY: &CStr = c"GetKeyDebug";
pub const WATCH: &CStr = c"WatchValueDebug";

impl From<&Option<ReadOptions>> for Trail {
    fn from(options: &Option<ReadOptions>) -> Self {
        Self(options.as_ref().and_then(|options| options.debug_id))
    }
}

fn event(kind: &'static CStr, Uid { first, second }: Uid) -> Event {
    Event::info(kind).about([first, second])
}

impl Trail {
    pub fn mark(self, host: &impl Host, kind: &'static CStr, location: &'static str) {
        if let Self(Some(id)) = self {
            let marked = event(kind, id)
                .detail(c"MonotonicTime", format!("{:.6}", host.now()))
                .detail(c"Location", location);
            host.report(marked);
        }
    }

    pub fn join(self, host: &impl Host, kind: &'static CStr, Self(to): Self) {
        if let (Self(Some(id)), Some(to)) = (self, to) {
            let to = to.abbreviated().to_string();
            host.report(event(kind, id).detail(c"To", to));
        }
    }

    pub fn branch(self, host: &impl Host, kind: &'static CStr) -> Self {
        let branch = Self(self.0.map(|_| Uid::random()));
        self.join(host, kind, branch);
        branch
    }

    pub fn applied(self, options: &Option<ReadOptions>) -> Option<ReadOptions> {
        options.clone().map(|options| ReadOptions {
            debug_id: self.0,
            ..options
        })
    }
}
