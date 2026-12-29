use std::{convert::Infallible, ffi::c_void};

use crustacean_exported::exported;
use crustacean_redwood_pager::{
    journal::{Entry, Journal, Rhythm, Tally, keep_journal, queue_entries},
    turns::Turns,
};
use futures::TryFutureExt;

use crate::{flow::RawCompletion, host::FlowHost, memory::Items};

#[repr(C)]
pub struct RawEntry {
    name: Items<u8>,
    value: i64,
}

unsafe extern "C-unwind" {
    fn crustacean_redwood_journal_clear();
    fn crustacean_redwood_journal_write_histograms(elapsed: f64);
    fn crustacean_redwood_journal_tally(tally: *mut Tally);
    fn crustacean_redwood_journal_turns() -> *const c_void;
    fn crustacean_redwood_journal_write(entries: Items<RawEntry>);
}

struct FlowJournal(FlowHost);

impl Journal for FlowJournal {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0
    }

    fn clear(&self) {
        unsafe { crustacean_redwood_journal_clear() };
    }

    fn write_histograms(&self, elapsed: f64) {
        unsafe { crustacean_redwood_journal_write_histograms(elapsed) };
    }

    fn write_report(&self) {
        let mut tally = Tally::default();
        unsafe { crustacean_redwood_journal_tally(&raw mut tally) };
        let turns = unsafe { crustacean_redwood_journal_turns().cast::<Turns>().as_ref() };
        let queue = turns.map_or_else(Vec::new, queue_entries);
        let entries = [tally.entries(), queue].concat();
        let raw: Vec<_> = entries
            .iter()
            .map(|Entry { name, value }| RawEntry {
                name: name.as_bytes().into(),
                value: *value,
            })
            .collect();
        unsafe { crustacean_redwood_journal_write(raw.as_slice().into()) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_redwood_journal_keep(
    rhythm: Rhythm,
    completion: RawCompletion,
) -> u64 {
    let journal = FlowJournal(FlowHost { id: [0, 0] });
    let kept = keep_journal(journal, rhythm).map_ok(|never: Infallible| match never {});
    completion.run::<()>(kept)
}
