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

use diary::{Effort, write};
use granary::{
    Sealing, agrees, crop_rows, granted, granules, is_readable, opened, past, serves, stored,
};
use load::visit;
use town::{Program, Town};

const KILLS: usize = 4;
const BETWEEN_KILLS: Duration = Duration::from_secs(5);
const PAST_READS: usize = 8;

fn is_archived(programs: [Program; 2], sealing: Sealing) {
    let granary = opened();
    let place = format!("file://{}/", granary.display());
    let knobs = [
        "--knob_bg_url",
        &place,
        "--knob_bg_snapshot_file_target_bytes",
        "200000",
        "--knob_bg_delta_bytes_before_compact",
        "60000",
        "--knob_bg_delta_file_target_bytes",
        "8000",
        "--knob_kms_connector_type",
        "FDBPerfKmsConnector",
    ];
    let mut town = Town::configured(&["unset"], &knobs, sealing.configuration());
    town.console("configure blob_granules_enabled:=1");
    let workers = programs.map(|program| town.join_with(program, "blob_worker", &knobs));
    granted(&town);
    let over = Arc::new(AtomicBool::new(false));
    let (folder, ending) = (town.folder.clone(), over.clone());
    let writer = thread::spawn(move || {
        visit(&folder, async move |database| {
            write(database, ending, 77, Effort::UntilConfirmed).await
        })
    });
    (0..KILLS).for_each(|round| {
        thread::sleep(BETWEEN_KILLS);
        let victim = workers[round % workers.len()];
        town.stop(victim);
        town.resume(victim);
    });
    thread::sleep(BETWEEN_KILLS);
    over.store(true, SeqCst);
    let asked = writer.join().unwrap();
    let (rows, last) = crop_rows(&town);
    assert!(
        granules(&town, &granary, last) == rows,
        "the last version differs"
    );
    let past = past(&asked, PAST_READS);
    past.into_iter()
        .for_each(|version| agrees(&town, &granary, &asked, version, "afterwards"));
    let files = stored(&granary).len();
    assert_eq!(is_readable(&granary), matches!(sealing, Sealing::Open));
    println!(
        "{programs:?} {sealing:?}: {} changes, {} rows, {files} files, roles {:?}",
        asked.len(),
        rows.len(),
        workers.map(|worker| serves(&town, worker, "BlobWorker")),
    );
    assert!(asked.len() > 500 && files > 20);
    fs::remove_dir_all(granary).unwrap();
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn granules_hold_every_commit_at_every_version() {
    let settings = [
        ([Program::Original, Program::Original], Sealing::Open),
        ([Program::Native, Program::Native], Sealing::Open),
        ([Program::Original, Program::Native], Sealing::WholeCluster),
        ([Program::Native, Program::Native], Sealing::WholeCluster),
    ];
    thread::scope(|scope| {
        settings.into_iter().for_each(|(programs, sealing)| {
            scope.spawn(move || is_archived(programs, sealing));
        });
    });
}
