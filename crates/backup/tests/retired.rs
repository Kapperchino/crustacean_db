mod bench;

use bench::{Bench, Dice, desk::Paper};
use crustacean_backup::{
    actor::Actor,
    file::craft::FileCraft,
    replica::craft::ReplicaCraft,
    task_bucket::{
        retired::{UNSUPPORTED, refuse},
        task::{Description, Priority},
    },
};
use crustacean_runtime::event::Severity;

const FILE_TASKS: [&[u8]; 4] = [
    b"file_backup_logs",
    b"abort_legacy_backup",
    b"file_backup_start",
    b"file_backup_erase_logs_5.2",
];
const REPLICA_TASKS: [&[u8]; 5] = [
    b"db_copy_log_range",
    b"db_copy_diff_logs",
    b"db_erase_log_range",
    b"db_backup_range",
    b"dr_abort_legacy_backup",
];

#[test]
fn tasks_from_before_six_three_are_known_and_retired() {
    FILE_TASKS
        .iter()
        .for_each(|kind| assert_eq!(FileCraft::named(kind), Some(FileCraft::Retired)));
    REPLICA_TASKS
        .iter()
        .for_each(|kind| assert_eq!(ReplicaCraft::named(kind), Some(ReplicaCraft::Retired)));
    assert_eq!(
        FileCraft::named(b"file_backup_start_5.2"),
        Some(FileCraft::Start)
    );
    assert_eq!(
        ReplicaCraft::named(b"dr_copy_logs"),
        Some(ReplicaCraft::FirstRound)
    );
    assert_eq!(FileCraft::named(b"unheard_of"), None);
}

#[test]
fn a_retired_task_fails_with_an_error() {
    let bench = Bench::new(&Dice::seeded(1));
    let task = Paper::described(&Description {
        kind: b"db_backup_range",
        version: 1,
        done: b"",
        priority: Priority::LOWEST,
    });
    let refused = Actor::launch(refuse(bench.clone(), task));
    assert_eq!(bench.finish(&refused), Err(UNSUPPORTED));
    let events = bench.events(c"RetiredBackupTask");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].severity, Severity::Error);
}
