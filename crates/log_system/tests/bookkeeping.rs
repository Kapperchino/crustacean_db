mod bench;

use std::collections::BTreeSet;

use bench::Bench;
use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log_system::{
    bookkeeping::{
        Epoch, Era, Milestones, Popper, Recruit, muster_backup_workers, oldest_backed_up,
    },
    history::Uid,
};
use crustacean_runtime::fault::Fault;

fn era(epoch: u64, recover_at: i64, backup_workers: usize) -> Era {
    Era {
        epoch: Epoch(epoch),
        begin: Version(recover_at - 10),
        end: Version(recover_at + 1),
        recover_at: Version(recover_at),
        backup_workers,
    }
}

fn milestones(recovered: i64, remote_recovered: i64, oldest_backup: u64) -> Milestones {
    Milestones {
        recovered: Version(recovered),
        remote_recovered: Version(remote_recovered),
        oldest_backup: Epoch(oldest_backup),
    }
}

#[test]
fn a_generation_is_kept_until_both_regions_and_the_backup_have_passed_it() {
    let eras = [era(4, 80, 0), era(3, 60, 0), era(2, 40, 0)];
    let needed = |milestones: Milestones| milestones.needed(&Bench::default(), &eras);
    assert_eq!(needed(milestones(100, 100, 5)), Ok(0));
    assert_eq!(needed(milestones(100, 70, 5)), Ok(1));
    assert_eq!(needed(milestones(80, 100, 5)), Ok(1));
    assert_eq!(needed(milestones(100, 100, 3)), Ok(2));
    assert_eq!(needed(milestones(100, 100, 2)), Ok(3));
}

#[test]
fn each_purged_generation_is_logged() {
    let bench = Bench::default();
    let eras = [era(4, 80, 0), era(3, 60, 0)];
    assert_eq!(milestones(70, 90, 5).needed(&bench, &eras), Ok(1));
    let expected = [
        "ToCoreStateOldestGenerationRecoverAtVersion",
        "AllOldGenerations",
        "AllOldGenerations",
        "PurgeOldTLogGeneration",
    ];
    assert_eq!(bench.kinds(), expected);
}

#[test]
fn generations_out_of_order_are_a_contradiction_in_simulation() {
    let bench = Bench::default();
    let unordered = [era(4, 60, 0), era(3, 90, 0)];
    let outcome = milestones(70, 70, 5).needed(&bench, &unordered);
    assert_eq!(outcome, Err(Fault::INTERNAL));
    let backed_up = [era(4, 60, 1), era(6, 50, 0)];
    let outcome = milestones(70, 70, 5).needed(&bench, &backed_up);
    assert_eq!(outcome, Err(Fault::INTERNAL));
}

#[test]
fn backup_workers_join_their_epoch_unless_they_already_left() {
    let bench = Bench::default();
    let recruit = |worker, epoch| Recruit {
        worker: Uid([worker, 0]),
        epoch: Epoch(epoch),
    };
    let recruits = [recruit(1, 9), recruit(2, 7), recruit(3, 6)];
    let left = BTreeSet::from([Uid([3, 0]), Uid([8, 0])]);
    let muster = muster_backup_workers(&bench, Epoch(9), &recruits, left);
    assert_eq!(muster.places, [Some(Epoch(9)), Some(Epoch(7)), None]);
    assert_eq!(muster.oldest, Epoch(7));
    assert_eq!(muster.dismissed, BTreeSet::from([Uid([8, 0])]));
    let kinds = ["AddBackupWorker", "AddBackupWorker", "SetOldestBackupEpoch"];
    assert_eq!(bench.kinds(), kinds);
}

#[test]
fn the_oldest_backed_up_epoch_still_has_workers() {
    let eras = [era(8, 80, 1), era(7, 60, 0), era(5, 40, 2), era(4, 20, 0)];
    assert_eq!(oldest_backed_up(Epoch(9), &eras), Epoch(5));
    assert_eq!(oldest_backed_up(Epoch(9), &eras[1..2]), Epoch(9));
}

#[test]
fn only_router_tags_are_shared_between_poppers() {
    let tag = |locality| Tag { locality, id: 3 };
    let router = tag(Locality::LOG_ROUTER);
    let mapped = tag(Locality::LOG_ROUTER_MAPPED);
    assert_eq!(Popper::LogRouter.shared_tag(router), mapped);
    let backup = tag(Locality::BACKUP);
    assert_eq!(Popper::BackupWorker.shared_tag(router), backup);
    assert_eq!(Popper::Other.shared_tag(router), router);
    let regional = tag(Locality(0));
    assert_eq!(Popper::LogRouter.shared_tag(regional), regional);
}
