use std::{cell::RefCell, rc::Rc};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_redwood_pager::{
    journal::{Entry, Journal, Operations, Pages, Rhythm, Tally, keep_journal, queue_entries},
    turns::Turns,
};
use crustacean_runtime::host::Host;
use futures::FutureExt;

struct Diary {
    host: Bench,
    notes: Rc<RefCell<Vec<String>>>,
}

impl Diary {
    fn note(&self, note: &str) {
        let time = self.host.now().round();
        self.notes.borrow_mut().push(format!("{note} {time}"));
    }
}

impl Journal for Diary {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }
    fn clear(&self) {
        self.note("clear");
    }
    fn write_histograms(&self, elapsed: f64) {
        self.note(&format!("histograms of {}", elapsed.round()));
    }
    fn write_report(&self) {
        self.note("report");
    }
}

#[test]
fn reports_and_histograms_keep_their_own_rhythm() {
    let host = Bench::new(Dice::seeded(1));
    let notes = Rc::new(RefCell::new(Vec::new()));
    let diary = Diary {
        host: host.clone(),
        notes: notes.clone(),
    };
    let rhythm = Rhythm {
        report_interval: 5.0,
        histogram_interval: 12.0,
    };
    let mut life = keep_journal(diary, rhythm).boxed_local();
    for _ in 0..14 {
        assert!((&mut life).now_or_never().is_none());
        host.run_for(1.0);
    }
    assert_eq!(
        notes.take(),
        [
            "clear 0",
            "report 5",
            "clear 5",
            "report 10",
            "clear 10",
            "histograms of 12 12",
        ]
    );
}

fn value(entries: &[Entry], name: &str) -> i64 {
    let found: Vec<_> = entries.iter().filter(|entry| entry.name == name).collect();
    assert_eq!(found.len(), 1, "{name}");
    found[0].value
}

#[test]
fn every_counter_is_reported_once_under_its_name() {
    let mut tally = Tally {
        operations: Operations {
            sets: 3,
            remap_skips: 4,
            ..Operations::default()
        },
        ..Tally::default()
    };
    tally.pager.accesses.0[1][3] = 5;
    tally.pager.accesses.0[3][6] = 6;
    tally.cache.moved = 7;
    tally.heights[0] = Pages {
        builds: 8,
        ..Pages::default()
    };
    tally.heights[4].accesses.0[2][0] = 9;
    tally.heights[4].accesses.0[3][5] = 10;

    let entries = tally.entries();
    assert_eq!(entries.len(), 21 + 7 + 4 + 5 * (13 + 17));
    assert_eq!(entries[0].name, "BTreePreload");
    let named = [
        ("OpSet", 3),
        ("PagerRemapSkip", 4),
        ("HitGetRPF", 5),
        ("WriteMeta", 6),
        ("PageCacheMoved", 7),
        ("L1PageBuild", 8),
        ("L5MissGet", 9),
        ("L5WriteLazyClr", 10),
    ];
    for (name, expected) in named {
        assert_eq!(value(&entries, name), expected, "{name}");
    }
    let order = |name: &str| entries.iter().position(|entry| entry.name == name);
    assert!(order("WriteMeta") < order("PageCacheCount"));
    assert!(order("DecodeCacheSize") < order("L1PageBuild"));
    assert!(order("L1DetachChild") < order("L1LookupCommit"));
}

#[test]
fn the_queue_reports_its_total_before_its_ranks() {
    let turns = Turns::new(4, &[1, 2]);
    let names: Vec<_> = queue_entries(&turns)
        .into_iter()
        .map(|entry| entry.name)
        .collect();
    assert_eq!(
        names,
        [
            "IOActiveTotal",
            "IOWaitingTotal",
            "IOActiveP0",
            "IOWaitingP0",
            "IOActiveP1",
            "IOWaitingP1",
        ]
    );
}
