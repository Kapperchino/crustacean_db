use std::convert::Infallible;

use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::future::try_join;

use crate::turns::{Rank, Traffic, Turns};

const HEIGHTS: usize = 5;
const ACCESSES: [&str; 4] = ["Lookup", "Hit", "Miss", "Write"];
const PAGER_CAUSES: Causes = Causes {
    reads: &[Cause::Prefetch, Cause::Metadata],
    writes: &[Cause::Metadata],
};
const TREE_CAUSES: Causes = Causes {
    reads: &[
        Cause::Commit,
        Cause::LazyClear,
        Cause::PointRead,
        Cause::RangeRead,
        Cause::FetchRange,
    ],
    writes: &[Cause::Commit, Cause::LazyClear],
};

#[derive(Clone, Copy)]
enum Cause {
    PointRead,
    FetchRange,
    RangeRead,
    Prefetch,
    Commit,
    LazyClear,
    Metadata,
}

impl Cause {
    const COUNT: usize = 7;

    fn name(self) -> &'static str {
        match self {
            Self::PointRead => "Get",
            Self::FetchRange => "FetchR",
            Self::RangeRead => "GetR",
            Self::Prefetch => "GetRPF",
            Self::Commit => "Commit",
            Self::LazyClear => "LazyClr",
            Self::Metadata => "Meta",
        }
    }
}

struct Causes {
    reads: &'static [Cause],
    writes: &'static [Cause],
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Operations {
    pub sets: u32,
    pub set_key_bytes: u32,
    pub set_value_bytes: u32,
    pub clears: u32,
    pub key_clears: u32,
    pub commits: u32,
    pub gets: u32,
    pub range_gets: u32,
    pub disk_writes: u32,
    pub disk_reads: u32,
    pub remap_frees: u32,
    pub remap_copies: u32,
    pub remap_skips: u32,
    pub cache_hits: u32,
    pub cache_misses: u32,
    pub probe_hits: u32,
    pub probe_misses: u32,
    pub unhit_evictions: u32,
    pub failed_evictions: u32,
    pub preloads: u32,
    pub extent_preloads: u32,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Accesses(pub [[u32; Cause::COUNT]; ACCESSES.len()]);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Pages {
    pub reads: u32,
    pub extent_reads: u32,
    pub builds: u32,
    pub extent_builds: u32,
    pub commit_starts: u32,
    pub modifications: u32,
    pub extent_modifications: u32,
    pub lazy_requeues: u32,
    pub extent_lazy_requeues: u32,
    pub lazy_frees: u32,
    pub extent_lazy_frees: u32,
    pub forced_updates: u32,
    pub detached_children: u32,
    pub accesses: Accesses,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Cache {
    pub count: i64,
    pub moved: i64,
    pub size: i64,
    pub decoded_size: i64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Tally {
    pub operations: Operations,
    pub pager: Pages,
    pub heights: [Pages; HEIGHTS],
    pub cache: Cache,
}

const _: () = assert!(size_of::<Tally>() == 1104);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub name: String,
    pub value: i64,
}

fn entry(name: impl Into<String>, value: u32) -> Entry {
    Entry {
        name: name.into(),
        value: value.into(),
    }
}

impl Operations {
    fn entries(&self) -> impl Iterator<Item = Entry> + use<> {
        [
            ("BTreePreload", self.preloads),
            ("BTreePreloadExt", self.extent_preloads),
            ("OpSet", self.sets),
            ("OpSetKeyBytes", self.set_key_bytes),
            ("OpSetValueBytes", self.set_value_bytes),
            ("OpClear", self.clears),
            ("OpClearKey", self.key_clears),
            ("OpGet", self.gets),
            ("OpGetRange", self.range_gets),
            ("OpCommit", self.commits),
            ("PagerDiskWrite", self.disk_writes),
            ("PagerDiskRead", self.disk_reads),
            ("PagerCacheHit", self.cache_hits),
            ("PagerCacheMiss", self.cache_misses),
            ("PagerProbeHit", self.probe_hits),
            ("PagerProbeMiss", self.probe_misses),
            ("PagerEvictUnhit", self.unhit_evictions),
            ("PagerEvictFail", self.failed_evictions),
            ("PagerRemapFree", self.remap_frees),
            ("PagerRemapCopy", self.remap_copies),
            ("PagerRemapSkip", self.remap_skips),
        ]
        .into_iter()
        .map(|(name, value)| entry(name, value))
    }
}

impl Accesses {
    fn entries(self, label: &str, Causes { reads, writes }: Causes) -> Vec<Entry> {
        std::iter::zip(ACCESSES, self.0)
            .zip([reads, reads, reads, writes])
            .flat_map(|((access, counts), causes)| {
                causes.iter().map(move |&cause| Entry {
                    name: format!("{label}{access}{}", cause.name()),
                    value: (counts[cause as usize] as i32).into(),
                })
            })
            .collect()
    }
}

impl Pages {
    fn entries(&self, height: usize) -> Vec<Entry> {
        let label = format!("L{height}");
        let counts = [
            ("PageBuild", self.builds),
            ("PageBuildExt", self.extent_builds),
            ("PageModify", self.modifications),
            ("PageModifyExt", self.extent_modifications),
            ("PageRead", self.reads),
            ("PageReadExt", self.extent_reads),
            ("PageCommitStart", self.commit_starts),
            ("LazyClearInt", self.lazy_requeues),
            ("LazyClearIntExt", self.extent_lazy_requeues),
            ("LazyClear", self.lazy_frees),
            ("LazyClearExt", self.extent_lazy_frees),
            ("ForceUpdate", self.forced_updates),
            ("DetachChild", self.detached_children),
        ];
        counts
            .into_iter()
            .map(|(name, value)| entry(format!("{label}{name}"), value))
            .chain(self.accesses.entries(&label, TREE_CAUSES))
            .collect()
    }
}

impl Cache {
    fn entries(&self) -> impl Iterator<Item = Entry> + use<> {
        [
            ("PageCacheCount", self.count),
            ("PageCacheMoved", self.moved),
            ("PageCacheSize", self.size),
            ("DecodeCacheSize", self.decoded_size),
        ]
        .into_iter()
        .map(|(name, value)| Entry {
            name: name.into(),
            value,
        })
    }
}

impl Tally {
    pub fn at_height(&mut self, height: usize) -> &mut Pages {
        match height {
            0 => &mut self.pager,
            height => &mut self.heights[height.min(HEIGHTS) - 1],
        }
    }

    pub fn entries(&self) -> Vec<Entry> {
        let heights = std::iter::zip(1.., &self.heights);
        self.operations
            .entries()
            .chain(self.pager.accesses.entries("", PAGER_CAUSES))
            .chain(self.cache.entries())
            .chain(heights.flat_map(|(height, pages)| pages.entries(height)))
            .collect()
    }
}

fn traffic_entries(label: String, traffic: Traffic) -> [Entry; 2] {
    let entry = |state, value: i32| Entry {
        name: format!("IO{state}{label}"),
        value: value.into(),
    };
    [
        entry("Active", traffic.running),
        entry("Waiting", traffic.waiting),
    ]
}

pub fn queue_entries(turns: &Turns) -> Vec<Entry> {
    let ranks = (0..turns.ranks()).flat_map(|rank| {
        let traffic = turns.traffic_at(Rank(rank));
        traffic_entries(format!("P{rank}"), traffic)
    });
    traffic_entries("Total".into(), turns.traffic())
        .into_iter()
        .chain(ranks)
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Rhythm {
    pub report_interval: f64,
    pub histogram_interval: f64,
}

pub trait Journal: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn clear(&self);
    fn write_histograms(&self, elapsed: f64);
    fn write_report(&self);
}

pub async fn keep_journal(journal: impl Journal, rhythm: Rhythm) -> Result<Infallible, Fault> {
    journal.clear();
    let histograms = keep_histograms(&journal, rhythm.histogram_interval);
    let reports = keep_reports(&journal, rhythm.report_interval);
    try_join(histograms, reports).await.map(|(never, _)| never)
}

fn pause(journal: &impl Journal, seconds: f64) -> Operation<()> {
    journal.host().pause(seconds, Priority::DEFAULT_DELAY)
}

async fn keep_histograms(journal: &impl Journal, interval: f64) -> Result<Infallible, Fault> {
    loop {
        let start = journal.host().now();
        pause(journal, interval).await?;
        journal.write_histograms(journal.host().now() - start);
    }
}

async fn keep_reports(journal: &impl Journal, interval: f64) -> Result<Infallible, Fault> {
    loop {
        pause(journal, interval).await?;
        journal.write_report();
        journal.clear();
    }
}
