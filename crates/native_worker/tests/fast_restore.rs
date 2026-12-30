#[allow(dead_code)]
mod agency;
mod diary;
mod granary;
#[allow(dead_code)]
mod load;
#[allow(dead_code)]
mod town;

use std::{
    fs,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    thread,
    time::Duration,
};

use agency::{agency, ordered};
use crustacean_core::version::Version;
use diary::{Asked, Effort, write};
use granary::{Sealing, crop_rows, is_readable, opened, replayed};
use load::visit;
use town::{Program, Town};

const KNOBS: [&str; 8] = [
    KEYS[0],
    KEYS[1],
    "--knob_fastrestore_num_loaders",
    "2",
    "--knob_fastrestore_num_appliers",
    "2",
    "--knob_fastrestore_versionbatch_max_bytes",
    "150000",
];
const BEFORE_THE_BACKUP: Duration = Duration::from_secs(8);
const KEYS: [&str; 2] = ["--knob_kms_connector_type", "FDBPerfKmsConnector"];

struct Archive {
    url: String,
    newest: Version,
    asked: Vec<Asked>,
}

fn figure(text: &str, name: &str) -> i64 {
    let (_, rest) = text.split_once(name).unwrap();
    let digits = rest
        .trim_start()
        .split(|letter: char| !letter.is_ascii_digit());
    digits.clone().next().unwrap().parse().unwrap()
}

fn archived(sealing: Sealing) -> Archive {
    let town = Town::configured(&["unset"], &KEYS, sealing.configuration());
    let _agent = agency(&town);
    let over = Arc::new(AtomicBool::new(false));
    let (folder, ending) = (town.folder.clone(), over.clone());
    let writer = thread::spawn(move || {
        visit(&folder, async move |database| {
            write(database, ending, 79, Effort::UntilConfirmed).await
        })
    });
    thread::sleep(BEFORE_THE_BACKUP);
    let shelf = opened();
    let base = format!("file://{}/", shelf.display());
    let words = ["start", "-C", "fdb.cluster", "-d", &base, "-s", "8", "-w"];
    ordered(&town, "fdbbackup", &words);
    over.store(true, SeqCst);
    let asked = writer.join().unwrap();
    assert_eq!(is_readable(&shelf), matches!(sealing, Sealing::Open));
    let container = fs::read_dir(&shelf).unwrap().next().unwrap().unwrap();
    let url = format!("{base}{}", container.file_name().to_string_lossy());
    let described = ordered(&town, "fdbbackup", &["describe", "--deep", "-d", &url]);
    Archive {
        newest: Version(figure(&described, "MaxRestorableVersion:")),
        url,
        asked,
    }
}

fn is_restored(archive: &Archive, programs: [Program; 5], sealing: Sealing) {
    let mut town = Town::configured(&["unset"], &KEYS, sealing.configuration());
    programs.iter().for_each(|program| {
        town.join_with(*program, "fast_restore", &KNOBS);
    });
    let cluster = ["--dest-cluster-file", "fdb.cluster"];
    let words = [&["start"], &cluster[..], &["-r", &archive.url, "-w"]].concat();
    ordered(&town, "fastrestore_tool", &words);
    let (rows, _) = crop_rows(&town);
    let expected = replayed(&archive.asked, archive.newest);
    println!(
        "{programs:?} {sealing:?}: {} rows, {} changes",
        rows.len(),
        archive.asked.len()
    );
    assert!(rows == expected, "{programs:?} restore something else");
}

fn is_restored_alike(sealing: Sealing) {
    let archive = archived(sealing);
    let (original, native) = (Program::Original, Program::Native);
    let companies = [
        [original; 5],
        [native; 5],
        [native, original, native, original, native],
    ];
    thread::scope(|scope| {
        companies.into_iter().for_each(|programs| {
            let archive = &archive;
            scope.spawn(move || is_restored(archive, programs, sealing));
        });
    });
}

#[test]
#[ignore = "needs an original fdbserver, fdbcli and fdbbackup"]
fn a_backup_is_restored_in_parallel_alike() {
    is_restored_alike(Sealing::Open);
}

#[test]
#[ignore = "needs an original fdbserver, fdbcli and fdbbackup"]
fn a_backup_of_an_encrypted_cluster_is_restored_in_parallel_alike() {
    is_restored_alike(Sealing::WholeCluster);
}
