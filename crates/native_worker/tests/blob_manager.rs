mod diary;
mod granary;
#[allow(dead_code)]
mod load;
#[allow(dead_code)]
mod town;

use std::{
    fs,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    thread,
    time::Duration,
};

use crustacean_backup::database::{Database, Dialect, Privilege, Transaction, persevere, transact};
use crustacean_blob::purge::Reach;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_native_database::{
    blob_ranges::{purge_finished, purged},
    transaction::NativeTransaction,
};
use crustacean_wire::interface::granules::BlobGranuleChunk;
use diary::{Asked, Change, Effort, Fate, write};
use granary::{
    Sealing, agrees, crop, crop_rows, granted, granules, hauled, is_readable, opened, past, serves,
    stored,
};
use load::visit;
use town::{Program, Town, eventually};

const KILLS: usize = 4;
const BETWEEN_KILLS: Duration = Duration::from_secs(6);
const PAST_READS: usize = 6;
const SEVERAL: usize = 3;
const THINNED: std::ops::Range<u32> = 50..950;

#[derive(Clone, Copy, Debug)]
struct Cast {
    manager: Program,
    worker: Program,
    sealing: Sealing,
}

fn total(town: &Town, manager: usize, name: &str) -> u64 {
    let reports = town.events_of(manager, "BlobManagerMetrics");
    let counts = reports.iter().map(|report| {
        let mut parts = report[name].split(' ');
        parts.next_back().unwrap().parse::<u64>().unwrap()
    });
    counts.max().unwrap_or(0)
}

fn thin(town: &Town) -> Asked {
    let [first, second] = [THINNED.start, THINNED.end].map(|row| format!("crop/{row:05}"));
    let range = KeyRange::new(first.clone().into(), second.clone().into()).unwrap();
    let version = visit(&town.folder, async move |database| {
        let transaction = database.begin(Dialect::ReadsItsWrites);
        persevere(&transaction, &[], async |transaction| {
            transaction.clear(&range)?;
            let stamp = transaction.versionstamp();
            transaction.commit().await?;
            stamp.await
        })
        .await
        .unwrap()
    });
    let (version, _) = version.split_first_chunk().unwrap();
    Asked {
        change: Change {
            kind: 1,
            first: first.into_bytes(),
            second: second.into_bytes(),
        },
        fate: Fate::Confirmed {
            version: i64::from_be_bytes(*version),
        },
    }
}

fn purge(town: &Town, granary: &Path, version: Version) {
    let before = stored(granary).len();
    visit(&town.folder, async move |database| {
        let key = purged(database.clone(), None, crop(), version, Reach::Expired).await;
        purge_finished(database, key.unwrap()).await.unwrap();
    });
    let after = stored(granary).len();
    println!("purging left {after} of {before} files");
    assert!(after < before);
}

fn chunks(town: &Town, version: Option<Version>) -> Option<Vec<BlobGranuleChunk>> {
    visit(&town.folder, async move |database| {
        let version = match version {
            Some(version) => version,
            None => NativeTransaction::begin(&database, Dialect::Native)
                .read_version()
                .await
                .unwrap(),
        };
        hauled(&database, version).await.map(|haul| haul.chunks)
    })
}

fn is_gone(town: &Town, granary: &Path, version: Version) -> bool {
    let is_kept = |chunk: &BlobGranuleChunk| {
        let mut files = chunk.snapshot_file.iter().chain(&chunk.delta_files);
        files.all(|file| {
            let name = String::from_utf8(file.name.to_vec()).unwrap();
            granary.join(name).exists()
        })
    };
    chunks(town, Some(version)).is_none_or(|chunks| !chunks.iter().all(is_kept))
}

fn is_managed(cast: Cast) {
    let granary = opened();
    let place = format!("file://{}/", granary.display());
    let knobs = [
        "--knob_bg_url",
        &place,
        "--knob_bg_snapshot_file_target_bytes",
        "30000",
        "--knob_bg_delta_bytes_before_compact",
        "30000",
        "--knob_bg_delta_file_target_bytes",
        "4000",
        "--knob_bg_merge_candidate_threshold_seconds",
        "4",
        "--knob_bg_merge_candidate_delay_seconds",
        "1",
        "--knob_shard_min_bytes_per_ksec",
        "1000000000",
        "--knob_kms_connector_type",
        "FDBPerfKmsConnector",
    ];
    let mut town = Town::configured(&["unset"], &knobs, cast.sealing.configuration());
    town.console("configure blob_granules_enabled:=1");
    let worker = town.join_with(cast.worker, "blob_worker", &knobs);
    let manager = town.join_with(cast.manager, "blob_manager", &knobs);
    granted(&town);
    let over = Arc::new(AtomicBool::new(false));
    let (folder, ending) = (town.folder.clone(), over.clone());
    let writer = thread::spawn(move || {
        visit(&folder, async move |database| {
            write(database, ending, 78, Effort::UntilConfirmed).await
        })
    });
    (0..KILLS).for_each(|round| {
        thread::sleep(BETWEEN_KILLS);
        let victim = [manager, worker][round % 2];
        town.stop(victim);
        town.resume(victim);
    });
    let divided = eventually(120, "several granules", || {
        let count = chunks(&town, None)?.len();
        (count >= SEVERAL).then_some(count)
    });
    over.store(true, SeqCst);
    let mut asked = writer.join().unwrap();
    asked.push(thin(&town));
    let merged = eventually(120, "merging", || {
        let count = chunks(&town, None)?.len();
        (count < divided).then_some(count)
    });
    let done = ["GranuleMerges", "CCRowsChecked"];
    eventually(120, "merging and checking by the manager", || {
        let done = done.map(|name| total(&town, manager, name));
        done.iter().all(|count| *count > 0).then_some(())
    });
    let (rows, last) = crop_rows(&town);
    assert!(
        granules(&town, &granary, last) == rows,
        "the last version differs"
    );
    let versions = past(&asked, PAST_READS);
    let agree = |version: &Version, moment| agrees(&town, &granary, &asked, *version, moment);
    versions
        .iter()
        .for_each(|version| agree(version, "before the purge"));
    let middle = versions.iter().max().copied().unwrap();
    purge(&town, &granary, middle);
    [middle, last]
        .iter()
        .for_each(|version| agree(version, "after the purge"));
    let oldest = versions.iter().min().copied().unwrap();
    assert!(oldest == middle || is_gone(&town, &granary, oldest));
    assert_eq!(is_readable(&granary), matches!(cast.sealing, Sealing::Open));
    let mismatches = total(&town, manager, "CCMismatches");
    println!(
        "{cast:?}: {} changes, {} rows, {divided} then {merged} granules, roles {}, counted {:?}",
        asked.len(),
        rows.len(),
        serves(&town, manager, "BlobManager"),
        done.map(|name| total(&town, manager, name)),
    );
    assert_eq!(mismatches, 0);
    fs::remove_dir_all(granary).unwrap();
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn granules_are_split_merged_checked_and_purged_alike() {
    let casts = [
        (Program::Original, Program::Original, Sealing::Open),
        (Program::Native, Program::Original, Sealing::Open),
        (Program::Native, Program::Native, Sealing::WholeCluster),
    ];
    thread::scope(|scope| {
        casts.into_iter().for_each(|(manager, worker, sealing)| {
            let cast = Cast {
                manager,
                worker,
                sealing,
            };
            scope.spawn(move || is_managed(cast));
        });
    });
}

const ROWS: usize = 8_000;
const ROWS_AT_ONCE: usize = 200;
const ROW_BYTES: usize = 500;
const SHARDS: usize = 110;

fn fill(town: &Town) {
    visit(&town.folder, async |database| {
        for first in (0..ROWS).step_by(ROWS_AT_ONCE) {
            let written = transact(&database, async |transaction| {
                (first..first + ROWS_AT_ONCE).try_for_each(|row| {
                    let value = format!("{row}-{}", "y".repeat(ROW_BYTES));
                    transaction.set(format!("crop/{row:05}").as_bytes(), value.as_bytes())
                })
            });
            written.await.unwrap();
        }
    });
}

fn shards(town: &Town) -> usize {
    let begin = b"\xff/keyServers/crop/".as_slice();
    let end = b"\xff/keyServers/crop0".as_slice();
    let range = KeyRange::new(begin.into(), end.into()).unwrap();
    visit(&town.folder, async move |database| {
        transact(&database, async |transaction| {
            transaction.claim(Privilege::ReadSystemKeys)?;
            Ok(transaction.scan(&range, 1_000_000).await?.complete()?.len())
        })
        .await
        .unwrap()
    })
}

fn granules_over_shards(manager: Program) -> Vec<usize> {
    let granary = opened();
    let place = format!("file://{}/", granary.display());
    let knobs = [
        "--knob_bg_url",
        &place,
        "--knob_bg_snapshot_file_target_bytes",
        "200000",
        "--knob_min_shard_bytes",
        "20000",
        "--knob_shard_bytes_per_sqrt_bytes",
        "0",
    ];
    let mut town = Town::configured(&["unset"], &knobs, Sealing::Open.configuration());
    town.console("configure blob_granules_enabled:=1");
    fill(&town);
    let divided = eventually(300, "many shards", || {
        let count = shards(&town);
        (count >= SHARDS).then_some(count)
    });
    town.join_with(Program::Original, "blob_worker", &knobs);
    let manager = town.join_with(manager, "blob_manager", &knobs);
    eventually(60, "the manager's turn", || {
        (serves(&town, manager, "BlobManager") > 0).then_some(())
    });
    granted(&town);
    let (rows, last) = crop_rows(&town);
    assert_eq!(rows.len(), ROWS);
    assert!(granules(&town, &granary, last) == rows);
    let chunks = chunks(&town, Some(last)).unwrap();
    let starts = chunks.iter().map(|chunk| {
        let digits = chunk.range.begin().slice("crop/".len()..);
        let row = String::from_utf8(digits.to_vec()).unwrap();
        format!("{row:0<5}").parse().unwrap()
    });
    let starts: Vec<usize> = starts.collect();
    println!("{divided} shards, {} granules at {starts:?}", starts.len());
    fs::remove_dir_all(granary).unwrap();
    starts
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn data_in_many_shards_is_divided_alike() {
    let [original, native] = thread::scope(|scope| {
        let runs = [Program::Original, Program::Native]
            .map(|manager| scope.spawn(move || granules_over_shards(manager)));
        runs.map(|run| run.join().unwrap())
    });
    let difference = original.len().abs_diff(native.len());
    assert!(original.len() > 10 && difference * 10 <= original.len());
}
