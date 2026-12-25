mod bench;

use std::collections::BTreeMap;

use bench::{Bench, Dice};
use bytes::Bytes;
use crustacean_backup::{
    keys::{self, Job, Jobs, WorkerStatus},
    progress::{Epoch, Progress, Saved, Span, Unfinished},
    uid::Uid,
    wire::Writer,
};
use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};

fn router(id: u16) -> Tag {
    Tag {
        locality: Locality::LOG_ROUTER,
        id,
    }
}

fn status(epoch: u64, version: i64, id: u16, total_tags: i32) -> WorkerStatus {
    WorkerStatus {
        epoch: Epoch(epoch),
        version: Version(version),
        tag: router(id),
        total_tags,
    }
}

fn recorded(statuses: &[WorkerStatus]) -> Progress {
    statuses
        .iter()
        .try_fold(Progress::default(), Progress::recorded)
        .expect("tag counts agree")
}

#[test]
fn unfinished_epochs_resume_after_the_saved_version() {
    let bench = Bench::new(&Dice::seeded(1));
    let span = Span {
        router_tags: 1,
        begin: Version(1),
        end: Version(100),
    };
    let expected = |start| {
        vec![Unfinished {
            epoch: Epoch(2),
            span,
            starts: Saved::from([(router(0), Version(start))]),
        }]
    };
    let mut fresh = Progress::default();
    assert_eq!(fresh.unfinished(&bench, [(Epoch(2), span)]), expected(1));
    let mut resumed = recorded(&[status(2, 50, 0, 1)]);
    assert_eq!(resumed.unfinished(&bench, [(Epoch(2), span)]), expected(51));
    let mut finished = recorded(&[status(2, 99, 0, 1)]);
    assert_eq!(finished.unfinished(&bench, [(Epoch(2), span)]), vec![]);
    assert_eq!(bench.reported(), 2);
}

struct Model {
    spans: BTreeMap<u64, Span>,
    saved: BTreeMap<u64, BTreeMap<u16, i64>>,
}

impl Model {
    fn rolled(dice: &Dice) -> Self {
        let tags = 1 + dice.below(4) as i32;
        let spans = (1..=1 + dice.below(5))
            .scan(1_i64, |end, epoch| {
                let begin = *end - dice.below(8).min(*end as u64) as i64;
                *end = begin + dice.below(40) as i64;
                Some((
                    epoch,
                    Span {
                        router_tags: (tags - dice.below(2) as i32).max(1),
                        begin: Version(begin),
                        end: Version(*end),
                    },
                ))
            })
            .filter(|_| !dice.one_in(6))
            .collect::<BTreeMap<_, _>>();
        let saved = (0..=6)
            .filter(|_| dice.one_in(2))
            .map(|epoch| {
                let saved = (0..tags as u16)
                    .filter(|_| !dice.one_in(3))
                    .map(|id| (id, dice.below(100) as i64))
                    .collect::<BTreeMap<_, _>>();
                (epoch, saved)
            })
            .filter(|(_, saved)| !saved.is_empty())
            .collect();
        Self { spans, saved }
    }

    fn statuses(&self) -> Vec<WorkerStatus> {
        self.saved
            .iter()
            .flat_map(|(epoch, saved)| {
                saved
                    .iter()
                    .map(|(id, version)| status(*epoch, *version, *id, 4))
            })
            .collect()
    }

    fn known(&self, epoch: u64, id: u16) -> Option<i64> {
        let own = self.saved.get(&epoch)?.get(&id).copied();
        let reaches = |span: &Span| i32::from(id) < span.router_tags;
        match self.spans.get(&epoch).is_some_and(reaches) {
            false => own,
            true => {
                let earlier = (0..epoch).rev().find_map(|epoch| self.known(epoch, id));
                own.max(earlier)
            }
        }
    }

    fn inherited(&self, epoch: u64, id: u16, begin: i64) -> Option<i64> {
        let reaches = |epoch: &u64| {
            (0..4)
                .filter_map(|id| self.known(*epoch, id))
                .any(|version| version >= begin)
        };
        (0..epoch)
            .rev()
            .filter(reaches)
            .find_map(|epoch| self.known(epoch, id))
    }

    fn unfinished(&self) -> Vec<Unfinished> {
        self.spans
            .iter()
            .map(|(epoch, span)| {
                let covered = self
                    .spans
                    .range(..epoch)
                    .next_back()
                    .map_or(-1, |(_, earlier)| earlier.end.0);
                let begin = span.begin.0.max(covered);
                let starts = (0..span.router_tags as u16)
                    .filter_map(|id| {
                        let saved = match self.saved.contains_key(epoch) {
                            true => self.known(*epoch, id),
                            false => self.inherited(*epoch, id, span.begin.0),
                        };
                        let next = saved.map_or(begin, |saved| begin.max(saved + 1));
                        saved
                            .is_none_or(|saved| saved + 1 < span.end.0)
                            .then_some((router(id), Version(next)))
                    })
                    .collect::<Saved>();
                Unfinished {
                    epoch: Epoch(*epoch),
                    span: *span,
                    starts,
                }
            })
            .filter(|unfinished| !unfinished.starts.is_empty())
            .collect()
    }
}

#[test]
fn unfinished_ranges_match_the_model() {
    (1..=20_000).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let model = Model::rolled(&dice);
        let bench = Bench::new(&dice);
        let spans = model
            .spans
            .iter()
            .map(|(epoch, span)| (Epoch(*epoch), *span));
        let unfinished = recorded(&model.statuses()).unfinished(&bench, spans);
        let starts: usize = unfinished.iter().map(|epoch| epoch.starts.len()).sum();
        assert_eq!(unfinished, model.unfinished(), "seed {seed}");
        assert_eq!(bench.reported(), starts, "seed {seed}");
    });
}

#[test]
fn epochs_have_one_number_of_tags() {
    let first = Progress::default().recorded(&status(1, 5, 0, 2));
    let second = first.and_then(|progress| progress.recorded(&status(1, 6, 1, 3)));
    assert!(second.is_err());
}

#[test]
fn stored_progress_reads_back() {
    let worker = Uid([0x0102_0304_0506_0708, 0x1112_1314_1516_1718]);
    let key = keys::progress_of(worker);
    let status = status(7, 1_000_000, 3, 5);
    let value = Bytes::from(&status);
    assert_eq!(keys::worker_of(&key), Ok(worker));
    assert!(keys::all_progress().contains(&key));
    assert_eq!(
        value.as_ref(),
        b"\x00\x00\x01\x63\xb0\x00\xdb\x0f\x07\0\0\0\0\0\0\0\x40\x42\x0f\0\0\0\0\0\xfe\x03\0\x05\0\0\0"
    );
    assert_eq!(WorkerStatus::try_from(&value), Ok(status));
}

#[test]
fn started_jobs_read_back() {
    let job = Job {
        id: Uid([1, 2]),
        version: Version(3),
    };
    let encoded = job.version;
    let value = job
        .id
        .write(Writer::default().u64(0x0FDB_00B0_6201_0001).i32(1))
        .version(encoded)
        .finish();
    assert_eq!(Jobs::try_from(&value), Ok(Jobs(vec![job])));
    assert_eq!(Jobs::try_from(&Bytes::new()), Ok(Jobs::default()));
}
