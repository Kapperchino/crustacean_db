mod bench;

use bench::{Bench, Dice};
use crustacean_backup::restore::plan::{Backup, BackupFile, Contents, Plan, VersionBatch};
use crustacean_core::version::Version;

const MAXIMUM_BYTES: f64 = 1000.0;

fn rows(version: i64, bytes: i64, index: i32) -> BackupFile {
    BackupFile {
        contents: Contents::Rows,
        name: format!("rows-{index}"),
        version: Version(version),
        begin: Version(version),
        end: Version(version),
        block_bytes: 64,
        bytes,
        index,
        partition: -1,
    }
}

fn log(begin: i64, end: i64, bytes: i64, index: i32) -> BackupFile {
    BackupFile {
        contents: Contents::Log,
        name: format!("log-{index}"),
        version: Version(begin),
        begin: Version(begin),
        end: Version(end),
        block_bytes: 64,
        bytes,
        index,
        partition: index % 3,
    }
}

struct Case {
    rows: Vec<BackupFile>,
    logs: Vec<BackupFile>,
    target: Version,
}

impl Case {
    fn random(bench: &Bench) -> Self {
        let dice = &bench.dice;
        let mut end = 1 + dice.below(20) as i64;
        let logs: Vec<BackupFile> = (0..1 + dice.below(12) as i32)
            .map(|index| {
                let begin = end - dice.below(2) as i64 * dice.below(end as u64) as i64;
                end += 1 + dice.below(60) as i64;
                log(begin, end, 1 + dice.below(2500) as i64, index)
            })
            .collect();
        let latest = logs.iter().map(|file| file.begin.0).max().unwrap_or(0);
        let target = latest + dice.below((end - latest) as u64) as i64;
        let rows = (0..dice.below(12) as i32)
            .map(|index| {
                let version = dice.below(target as u64 + 1) as i64;
                rows(version, 1 + dice.below(400) as i64, 100 + index)
            })
            .collect();
        Self {
            rows,
            logs,
            target: Version(target),
        }
    }

    fn plan(&self, bench: &Bench) -> Vec<VersionBatch> {
        let backup = Backup::new(self.rows.clone(), self.logs.clone());
        Plan::build(bench, &backup, self.target, MAXIMUM_BYTES)
            .0
            .into_values()
            .collect()
    }
}

fn overlaps(batch: &VersionBatch, file: &BackupFile) -> bool {
    file.begin < batch.end && file.end > batch.begin
}

#[test]
fn every_version_up_to_the_target_is_in_one_batch() {
    (0..20_000).for_each(|seed| {
        let bench = Bench::new(&Dice::seeded(seed));
        let case = Case::random(&bench);
        let batches = case.plan(&bench);
        assert!(
            (1..)
                .zip(&batches)
                .all(|(index, batch)| batch.index == index)
        );
        assert_eq!(batches[0].begin, Version(0), "seed {seed}");
        assert!(batches.windows(2).all(|pair| pair[0].end == pair[1].begin));
        let last = batches.last().expect("a backup has files").end;
        assert!(last > case.target, "seed {seed}");
    });
}

#[test]
fn every_file_is_in_the_batches_that_need_it() {
    (0..20_000).for_each(|seed| {
        let bench = Bench::new(&Dice::seeded(seed));
        let case = Case::random(&bench);
        let batches = case.plan(&bench);
        case.logs.iter().for_each(|file| {
            batches.iter().for_each(|batch| {
                assert!(
                    batch.logs.contains(file) || !overlaps(batch, file),
                    "seed {seed}"
                );
            });
        });
        case.rows
            .iter()
            .filter(|file| file.version <= case.target)
            .for_each(|file| {
                let holders: Vec<&VersionBatch> = batches
                    .iter()
                    .filter(|batch| batch.rows.contains(file))
                    .collect();
                assert_eq!(holders.len(), 1, "seed {seed}");
                assert!((holders[0].begin..holders[0].end).contains(&file.version));
            });
    });
}

fn bytes_at(batch: &VersionBatch, version: i64) -> f64 {
    let logs: f64 = batch
        .logs
        .iter()
        .filter(|file| (file.begin.0..file.end.0).contains(&version))
        .map(|file| file.bytes as f64 / (file.end.0 - file.begin.0) as f64)
        .sum();
    let rows: f64 = batch
        .rows
        .iter()
        .filter(|file| file.version.0 == version)
        .map(|file| file.bytes as f64)
        .sum();
    logs + rows
}

#[test]
fn only_one_version_or_the_last_batch_exceeds_the_limit() {
    (0..20_000).for_each(|seed| {
        let bench = Bench::new(&Dice::seeded(seed));
        let batches = Case::random(&bench).plan(&bench);
        let (_, earlier) = batches.split_last().expect("a backup has files");
        assert!(
            earlier.iter().all(|batch| {
                batch.bytes <= MAXIMUM_BYTES
                    || batch.bytes - bytes_at(batch, batch.end.0 - 1) < 1.0 + 1e-6
            }),
            "seed {seed}"
        );
    });
}

#[test]
fn a_large_version_is_split_off_like_upstream_does() {
    let bench = Bench::new(&Dice::seeded(1));
    let case = Case {
        rows: vec![rows(40, 5000, 100)],
        logs: vec![log(1, 101, 3000, 0)],
        target: Version(100),
    };
    let ends: Vec<i64> = case.plan(&bench).iter().map(|batch| batch.end.0).collect();
    assert_eq!(ends, [20, 30, 35, 38, 39, 40, 41, 101]);
}
