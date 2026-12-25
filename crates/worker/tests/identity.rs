mod bench;
mod drawer;

use std::pin::pin;

use bench::Bench;
use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::Severity,
    fault::{Fault, Origin},
    host::Setting,
    promise::Promise,
};
use crustacean_wire::{greeting::ProtocolVersion, uid::Uid};
use crustacean_worker::{
    cabinet::Access,
    identity::{CLUSTER, PROCESS, keep_cluster_id, process_id, read_id},
    priority::{ControllerPriority, Eligibility},
    software::{Running, SoftwareVersion, VERSIONS, checked, compatible, record},
    stamped::stamped,
};
use drawer::{Drawer, FRESH, Reading, Written, written_by_upstream};
use futures::FutureExt;

const CURRENT: ProtocolVersion = ProtocolVersion(0x0FDB_00B0_7300_0000);
const LOWEST: ProtocolVersion = ProtocolVersion(0x0FDB_00B0_7200_0000);
const READY_STORAGE: ProtocolVersion = ProtocolVersion(0x0FDB_00B0_7101_0000);
const TESTING_STORAGE: ProtocolVersion = ProtocolVersion(0x0FDB_00B0_7001_0001);
const CACHE_ROLE: ProtocolVersion = ProtocolVersion(0x0FDB_00B0_6301_0000);
const RUNNING: Running = Running {
    current: CURRENT,
    lowest_compatible: LOWEST,
};

fn written(name: &str) -> Vec<Written> {
    let mut files = written_by_upstream();
    files.retain(|file| file.name == name);
    files
}

fn trimmed(contents: &[u8]) -> &[u8] {
    let end = contents
        .iter()
        .rposition(|byte| *byte != 0)
        .map_or(0, |at| at + 1);
    &contents[..end]
}

fn finished<T>(work: impl Future<Output = T>) -> T {
    work.now_or_never()
        .expect("no operation of the drawer waits")
}

fn software(
    newest: ProtocolVersion,
    last: ProtocolVersion,
    lowest: ProtocolVersion,
) -> SoftwareVersion {
    SoftwareVersion {
        newest: newest.0,
        last_run: last.0,
        lowest_compatible: lowest.0,
    }
}

#[test]
fn ids_written_by_upstream_are_read_and_written_the_same() {
    let bench = Bench::new(Setting::Real);
    let ids: Vec<Written> = [PROCESS, CLUSTER].into_iter().flat_map(written).collect();
    assert_eq!(ids.len(), 8);
    ids.into_iter().for_each(|file| {
        let id = read_id(&bench, file.contents.clone().into()).unwrap();
        let protocol = u64::from_le_bytes(*file.contents.first_chunk().unwrap());
        let again = stamped(ProtocolVersion(protocol), &id.to_bytes());
        assert_eq!(trimmed(&again), trimmed(&file.contents), "{}", file.release);
        assert_ne!(id, Uid::default());
    });
    assert!(bench.reports.borrow().is_empty());
}

#[test]
fn an_upgraded_process_keeps_its_id() {
    written(PROCESS).into_iter().for_each(|file| {
        let bench = Bench::new(Setting::Simulated);
        let drawer = Drawer::holding(PROCESS, &file.contents);
        let identity = finished(process_id(bench, drawer.clone())).unwrap();
        assert_eq!(identity.id.to_bytes(), file.contents[8..24]);
        assert_eq!(drawer.contents(PROCESS), file.contents);
        assert_eq!(*drawer.opened.borrow(), [Access::Locked]);
    });
}

#[test]
fn a_new_process_writes_its_id_and_reads_it_back() {
    let drawer = Drawer::default();
    let identity = finished(process_id(Bench::new(Setting::Real), drawer.clone())).unwrap();
    assert_eq!(identity.id, FRESH);
    assert!(identity.held.is_some());
    assert_eq!(
        *drawer.opened.borrow(),
        [Access::Locked, Access::LockedReplacement, Access::Locked]
    );
    assert_eq!(
        drawer.contents(PROCESS)[..8],
        written(PROCESS)[0].contents[..8]
    );
}

#[test]
fn an_id_file_that_was_waited_for_is_closed_before_the_answer() {
    let arrival = Promise::default();
    let drawer = Drawer {
        reading: Reading::After(arrival.clone()),
        ..Drawer::holding(PROCESS, &written(PROCESS)[0].contents)
    };
    let mut work = pin!(process_id(Bench::new(Setting::Real), drawer));
    assert!(work.as_mut().now_or_never().is_none());
    arrival.settle(Ok(()));
    let identity = work.now_or_never().unwrap().unwrap();
    assert!(identity.held.is_none());
}

#[test]
fn a_damaged_process_id_is_replaced_only_in_simulation() {
    let damaged = Drawer::holding(PROCESS, b"damage");
    let simulated = finished(process_id(Bench::new(Setting::Simulated), damaged));
    assert_eq!(simulated.unwrap().id, FRESH);
    let damaged = Drawer::holding(PROCESS, b"damage");
    let bench = Bench::new(Setting::Real);
    let real = finished(process_id(bench.clone(), damaged.clone()));
    assert_eq!(real.unwrap_err().code, ErrorCode::SERIALIZATION_FAILED);
    assert_eq!(bench.kinds(), ["SerializationFailed", "OpenProcessIdError"]);
    assert_eq!(damaged.complaints.get(), 1);
}

#[test]
fn an_id_from_a_release_that_is_too_new_is_refused() {
    let bench = Bench::new(Setting::Real);
    let future = stamped(ProtocolVersion(0x0FDB_00B0_7500_0000), &FRESH.to_bytes());
    let refused = read_id(&bench, future.into()).unwrap_err();
    assert_eq!(refused.code, ErrorCode::INCOMPATIBLE_PROTOCOL_VERSION);
    assert_eq!(bench.kinds(), ["FutureProtocolVersion"]);
    assert_eq!(bench.details(0), ["Version=fdb00b075000000"]);
    let ancient = stamped(ProtocolVersion(0x0FDB_00A1_0000_0000), &FRESH.to_bytes());
    assert!(read_id(&bench, ancient.into()).is_err());
    assert_eq!(bench.kinds()[1], "InvalidSerializationVersion");
    assert_eq!(bench.severities(), [Severity::Error, Severity::Alarm]);
}

#[test]
fn a_cluster_id_is_written_once() {
    let bench = Bench::new(Setting::Real);
    let drawer = Drawer::default();
    let expected = &written(CLUSTER)[0].contents;
    let id = Uid::from_bytes(*expected[8..].first_chunk().unwrap());
    let keep = |id| finished(keep_cluster_id(bench.clone(), drawer.clone(), CURRENT, id));
    assert_eq!(keep(id), Ok(()));
    assert_eq!(drawer.contents(CLUSTER), trimmed(expected));
    assert_eq!(keep(FRESH), Ok(()));
    assert_eq!(drawer.contents(CLUSTER), trimmed(expected));
}

#[test]
fn an_injected_error_is_logged_but_not_printed() {
    let bench = Bench::new(Setting::Simulated);
    let drawer = Drawer::default();
    drawer.refusal.set(Some(Fault {
        origin: Origin::Injected,
        ..Fault::IO
    }));
    let outcome = finished(process_id(bench.clone(), drawer.clone()));
    assert_eq!(outcome.unwrap_err().code, ErrorCode::IO_ERROR);
    assert_eq!(bench.kinds(), ["OpenProcessIdError"]);
    assert_eq!(drawer.complaints.get(), 0);
}

#[test]
fn a_cancelled_open_is_silent() {
    let bench = Bench::new(Setting::Real);
    let drawer = Drawer::default();
    drawer.refusal.set(Some(Fault::CANCELLED));
    let outcome = finished(process_id(bench.clone(), drawer.clone()));
    assert_eq!(outcome.unwrap_err(), Fault::CANCELLED);
    assert!(bench.reports.borrow().is_empty());
    assert_eq!(drawer.complaints.get(), 0);
}

#[test]
fn fitness_files_of_upstream_are_read_and_written_the_same() {
    let bench = Bench::new(Setting::Simulated);
    let files = written("fitness");
    assert_eq!(files.len(), 4);
    files.into_iter().for_each(|file| {
        let priority = ControllerPriority::read(&bench, "fitness", file.contents.clone().into());
        assert_eq!(priority.unwrap().unwrap().encoded(), file.contents);
    });
}

#[test]
fn a_fitness_file_with_a_tail_is_corrupt() {
    let priority = ControllerPriority {
        class_fitness: 1,
        eligibility: Eligibility::Excluded,
        data_center_fitness: 3,
    };
    let longer = Bytes::from([&priority.encoded()[..], &[0]].concat());
    let bench = Bench::new(Setting::Real);
    let read = ControllerPriority::read(&bench, "folder/fitness", longer.clone());
    assert_eq!(read, Ok(None));
    assert_eq!(bench.kinds(), ["FitnessFileCorrupted"]);
    assert_eq!(bench.details(0), ["filePath=folder/fitness"]);
    let simulated = Bench::new(Setting::Simulated);
    assert!(ControllerPriority::read(&simulated, "fitness", longer).is_err());
}

#[test]
fn software_versions_are_written_byte_for_byte_like_upstream() {
    let files = written(VERSIONS);
    assert_eq!(files.len(), 4);
    files.into_iter().for_each(|file| {
        let bench = Bench::new(Setting::Simulated);
        let drawer = Drawer::holding(VERSIONS, &file.contents);
        let version = finished(compatible(&bench, &drawer, CURRENT)).unwrap();
        let writer = ProtocolVersion(version.last_run);
        finished(record(&bench, &drawer, writer, version)).unwrap();
        assert_eq!(trimmed(&drawer.contents(VERSIONS)), trimmed(&file.contents));
    });
}

#[test]
fn an_upgrade_from_each_release_is_recorded() {
    let expected = software(CURRENT, CURRENT, LOWEST);
    let recorded = |drawer: Drawer| {
        let bench = Bench::new(Setting::Simulated);
        finished(checked(bench.clone(), drawer.clone(), FRESH, RUNNING)).unwrap();
        assert_eq!(
            finished(compatible(&bench, &drawer, CURRENT)),
            Ok(expected.clone())
        );
        bench.kinds()
    };
    written(VERSIONS).into_iter().for_each(|file| {
        let kinds = recorded(Drawer::holding(VERSIONS, &file.contents));
        assert_eq!(kinds, ["SWVersionCompatible", "VerifiedNewSoftwareVersion"]);
    });
    assert_eq!(
        recorded(Drawer::default()),
        [
            "NoPreviousSWVersion",
            "SWVersionCompatible",
            "VerifiedNewSoftwareVersion"
        ]
    );
}

#[test]
fn a_downgrade_keeps_the_newest_version_and_its_limit() {
    let bench = Bench::new(Setting::Simulated);
    let drawer = Drawer::default();
    let newest = ProtocolVersion(0x0FDB_00B0_7400_0000);
    let saved = software(newest, newest, LOWEST);
    finished(record(&bench, &drawer, CURRENT, saved)).unwrap();
    finished(checked(bench.clone(), drawer.clone(), FRESH, RUNNING)).unwrap();
    assert_eq!(
        finished(compatible(&bench, &drawer, CURRENT)),
        Ok(software(newest, CURRENT, LOWEST))
    );
    assert_eq!(
        bench.details(0),
        [
            "SWVersion=Newest: 0x0FDB00B074000000, Last: 0x0FDB00B074000000, MinCompatible: 0x0FDB00B072000000"
        ]
    );
}

#[test]
fn an_unusable_version_file_stops_the_process() {
    let empty = Drawer::holding(VERSIONS, b"");
    let bench = Bench::new(Setting::Real);
    let outcome = finished(checked(bench.clone(), empty, FRESH, RUNNING));
    assert_eq!(outcome.unwrap_err().code, ErrorCode::FILE_CORRUPT);
    assert_eq!(
        bench.kinds(),
        [
            "OpenReadSWVersionFileError",
            "SWVersionCompatibilityCheckError"
        ]
    );
}

#[test]
fn no_version_history() {
    let bench = Bench::new(Setting::Simulated);
    let version = finished(compatible(&bench, &Drawer::default(), READY_STORAGE));
    assert_eq!(version, Ok(SoftwareVersion::UNKNOWN));
}

#[test]
fn a_written_version_is_verified() {
    let bench = Bench::new(Setting::Simulated);
    let drawer = Drawer::default();
    let version = software(READY_STORAGE, READY_STORAGE, TESTING_STORAGE);
    finished(record(&bench, &drawer, CURRENT, version.clone())).unwrap();
    assert_eq!(
        finished(compatible(&bench, &drawer, READY_STORAGE)),
        Ok(version)
    );
}

#[test]
fn a_compatible_older_version_runs() {
    let bench = Bench::new(Setting::Simulated);
    let drawer = Drawer::default();
    let first = software(READY_STORAGE, READY_STORAGE, TESTING_STORAGE);
    let second = software(READY_STORAGE, TESTING_STORAGE, TESTING_STORAGE);
    [first, second].into_iter().for_each(|version| {
        finished(record(&bench, &drawer, CURRENT, version.clone())).unwrap();
        assert_eq!(
            finished(compatible(&bench, &drawer, READY_STORAGE)),
            Ok(version)
        );
    });
}

#[test]
fn an_incompatible_older_version_is_refused() {
    let bench = Bench::new(Setting::Simulated);
    let drawer = Drawer::default();
    let version = software(READY_STORAGE, READY_STORAGE, TESTING_STORAGE);
    finished(record(&bench, &drawer, CURRENT, version)).unwrap();
    let refused = finished(compatible(&bench, &drawer, CACHE_ROLE)).unwrap_err();
    assert_eq!(refused.code, ErrorCode::INCOMPATIBLE_SOFTWARE_VERSION);
    assert_eq!(bench.kinds(), ["OpenReadSWVersionFileError"]);
}

#[test]
fn a_newer_version_runs() {
    let bench = Bench::new(Setting::Simulated);
    let drawer = Drawer::default();
    let older = software(TESTING_STORAGE, TESTING_STORAGE, CACHE_ROLE);
    let newer = software(READY_STORAGE, READY_STORAGE, TESTING_STORAGE);
    [older, newer].into_iter().for_each(|version| {
        finished(record(&bench, &drawer, CURRENT, version.clone())).unwrap();
        assert_eq!(
            finished(compatible(&bench, &drawer, READY_STORAGE)),
            Ok(version)
        );
    });
}
