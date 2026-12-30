mod agency;
mod diary;
#[allow(dead_code)]
mod load;
#[allow(dead_code)]
mod town;

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    thread,
    time::Duration,
};

use agency::{agency, ordered};
use crustacean_backup::database::{Transaction, transact};
use crustacean_core::key::KeyRange;
use diary::{Asked, Change, Effort, Fate, write};
use load::visit;
use town::{Program, Town, eventually};

const KEYS: [&str; 2] = ["--knob_kms_connector_type", "FDBPerfKmsConnector"];
const BLOCK: usize = 1 << 20;
const KILLS: usize = 3;
const BETWEEN_KILLS: Duration = Duration::from_secs(6);

#[derive(Clone, Copy, Debug)]
enum Sealing {
    Open,
    WholeCluster,
}

impl Sealing {
    fn town(self) -> Town {
        let mode = match self {
            Self::Open => "single ssd-redwood-1",
            Self::WholeCluster => "single ssd-redwood-1 encryption_at_rest_mode=cluster_aware",
        };
        Town::configured(&["unset"], &KEYS, mode)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Place {
    version: i64,
    sub: u32,
}

type Records = BTreeMap<Place, Change>;

struct LogFile {
    path: PathBuf,
    begin: i64,
    end: i64,
}

impl LogFile {
    fn listed(path: PathBuf) -> Option<Self> {
        let name = path.file_name()?.to_str()?.to_owned();
        let mut parts = name.strip_prefix("log,")?.split(',');
        let mut version = || parts.next()?.parse().ok();
        Some(Self {
            begin: version()?,
            end: version()?,
            path,
        })
    }

    fn records(&self) -> Records {
        let contents = fs::read(&self.path).unwrap();
        contents.chunks(BLOCK).flat_map(block_records).collect()
    }
}

fn block_records(block: &[u8]) -> Vec<(Place, Change)> {
    let mut rest = &block[4..];
    let mut records = Vec::new();
    while rest.first().is_some_and(|byte| *byte != 0xff) {
        let (version, after) = rest.split_first_chunk().unwrap();
        let (sub, after) = after.split_first_chunk().unwrap();
        let (length, after) = after.split_first_chunk().unwrap();
        let (body, after) = after.split_at(u32::from_be_bytes(*length) as usize);
        let place = Place {
            version: i64::from_be_bytes(*version),
            sub: u32::from_be_bytes(*sub),
        };
        records.push((place, Change::logged(body)));
        rest = after;
    }
    records
}

fn files_under(folder: &Path) -> Vec<PathBuf> {
    let entries = fs::read_dir(folder).into_iter().flatten().flatten();
    let paths = entries.map(|entry| entry.path());
    paths
        .flat_map(|path| match path.is_dir() {
            true => files_under(&path),
            false => vec![path],
        })
        .collect()
}

fn log_files(archive: &Path) -> Vec<LogFile> {
    let paths = files_under(archive).into_iter();
    let finished = paths.filter(|path| path.extension().is_none_or(|ending| ending != "temp"));
    let logs = finished.filter(|path| path.components().any(|part| part.as_os_str() == "plogs"));
    let mut files: Vec<LogFile> = logs.filter_map(LogFile::listed).collect();
    files.sort_by_key(|file| (file.begin, file.end));
    files
}

fn reach(files: &[LogFile]) -> i64 {
    let begin = files.first().map_or(0, |file| file.begin);
    files.iter().fold(begin, |reached, file| {
        match (file.begin..=file.end).contains(&reached) {
            true => file.end,
            false => reached,
        }
    })
}

fn is_archivist(town: &Town, member: usize) -> Option<()> {
    let roles = town.events_of(member, "Role");
    let mut roles = roles.iter();
    let is_begun = roles.any(|role| role["As"] == "Backup" && role["Transition"] == "Begin");
    is_begun.then_some(())
}

fn begin_backup(town: &Town, archive: &Path) {
    fs::create_dir_all(archive).unwrap();
    let place = format!("file://{}", archive.display());
    let words = [
        "start",
        "-C",
        "fdb.cluster",
        "-d",
        &place,
        "-z",
        "-s",
        "3600",
        "--initial-snapshot-interval",
        "0",
        "--partitioned-log-experimental",
    ];
    ordered(town, "fdbbackup", &words);
    eventually(90, "the first snapshot", || {
        let state = ordered(town, "fdbbackup", &["status", "-C", "fdb.cluster"]);
        state.contains("is restorable").then_some(())
    });
}

fn is_explained(asked: &[Asked], logged: &[(Place, Change)]) {
    let mut open = logged.iter().peekable();
    let missing = asked.iter().filter(|asked| {
        let next = open.next_if(|(place, change)| {
            let is_in_place = match asked.fate {
                Fate::Confirmed { version } => place.version == version,
                Fate::Doubtful => true,
            };
            is_in_place && *change == asked.change
        });
        next.is_none() && asked.fate != Fate::Doubtful
    });
    let missing: Vec<&Asked> = missing.take(3).collect();
    assert!(missing.is_empty(), "not in the logs: {missing:?}");
    assert_eq!(open.next(), None, "nobody asked for this");
}

fn is_archived(program: Program, sealing: Sealing) {
    let mut town = sealing.town();
    let member = town.join_with(program, "backup", &KEYS);
    town.console("configure backup_worker_enabled:=1");
    eventually(90, "the recruitment", || is_archivist(&town, member));
    let _agency = agency(&town);
    let archive = fs::canonicalize(&town.folder).unwrap().join("backups");
    begin_backup(&town, &archive);
    let over = Arc::new(AtomicBool::new(false));
    let (folder, ending) = (town.folder.clone(), over.clone());
    let seed = member as u64 + 40;
    let writer = thread::spawn(move || {
        visit(&folder, async move |database| {
            write(database, ending, seed, Effort::Once).await
        })
    });
    (0..KILLS).for_each(|_| {
        thread::sleep(BETWEEN_KILLS);
        town.stop(member);
        town.resume(member);
    });
    thread::sleep(BETWEEN_KILLS);
    over.store(true, SeqCst);
    let asked = writer.join().unwrap();
    let (rows, version) = visit(&town.folder, async |database| {
        transact(&database, async |transaction| {
            let range = KeyRange::new("crop/".into(), "crop0".into()).unwrap();
            let rows = transaction.scan(&range, 1_000_000).await?.complete()?;
            Ok((rows, transaction.read_version().await?))
        })
        .await
        .unwrap()
    });
    eventually(90, "the logs of the last commits", || {
        (reach(&log_files(&archive)) > version.0).then_some(())
    });
    let mut logged = Records::new();
    log_files(&archive)
        .iter()
        .flat_map(LogFile::records)
        .for_each(|(place, change)| {
            let kept = logged.entry(place).or_insert_with(|| change.clone());
            assert_eq!(*kept, change, "two files disagree about {place:?}");
        });
    let logged = logged.into_iter();
    let logged = logged.filter(|(_, change)| change.first.starts_with(b"crop/"));
    let logged: Vec<_> = logged.collect();
    is_explained(&asked, &logged);
    let mut replayed = BTreeMap::new();
    logged
        .iter()
        .for_each(|(_, change)| change.replay(&mut replayed));
    let rows = rows
        .into_iter()
        .map(|row| (row.key.to_vec(), row.value.to_vec()));
    let rows: BTreeMap<_, _> = rows.collect();
    assert!(rows == replayed, "the logs replay to something else");
    let saved = town.events_of(member, "BackupWorkerSave").len();
    println!(
        "{program:?} {sealing:?}: {} changes asked for, {} logged, {} rows, {saved} files by the worker",
        asked.len(),
        logged.len(),
        rows.len(),
    );
    assert!(logged.len() > 500 && saved > 0);
}

#[test]
#[ignore = "needs an original fdbserver, fdbcli and fdbbackup"]
fn every_commit_is_in_the_partitioned_logs() {
    thread::scope(|scope| {
        [Program::Original, Program::Native]
            .into_iter()
            .flat_map(|program| {
                [Sealing::Open, Sealing::WholeCluster].map(|sealing| (program, sealing))
            })
            .for_each(|(program, sealing)| {
                scope.spawn(move || is_archived(program, sealing));
            });
    });
}
