use crustacean_backup::{container::place::RelativePaths, tool::settings::Named};
use crustacean_native_backup::{
    knobs::{Chosen, Remark},
    settings::Tuning,
};
use crustacean_web::{blob::knobs::Knob, connection::Verbosity};

fn chosen(knobs: &[[&str; 2]]) -> Chosen {
    let knobs = knobs.iter().map(|[name, value]| Named {
        name: (*name).to_owned(),
        value: (*value).to_owned(),
    });
    Chosen::read(&knobs.collect::<Vec<_>>())
}

#[test]
fn nothing_chosen_means_the_values_of_upstream() {
    let tuning = Tuning::default();
    assert_eq!(tuning.replicas.read_ahead_bytes, 33_333_333);
    assert_eq!(tuning.replicas.block_versions, 100_000);
    assert_eq!(tuning.replicas.range_seconds, 30.0);
    assert_eq!(tuning.files.least_wait_seconds, 15.0);
    assert_eq!(tuning.shelf.longest_log, 21_000_000);
    assert_eq!(tuning.tasks.timeout_versions, 60_000_000);
    assert_eq!(tuning.store.defaults[Knob::ConcurrentRequests], 45);
    assert_eq!(tuning.wire.read_bytes, 128 * 1024);
}

#[test]
fn a_chosen_knob_moves_those_that_follow_from_it() {
    let chosen = chosen(&[
        ["backup_tasks_per_agent", "20"],
        ["log-range-block-size", "500000"],
        ["copy_log_block_size", "7"],
        ["taskbucket_timeout_versions", "4000000"],
    ]);
    let tuning = Tuning::from(&chosen);
    assert_eq!(tuning.office.tasks, 20);
    assert_eq!(tuning.store.defaults[Knob::ConcurrentUploads], 40);
    assert_eq!(tuning.store.deletions, 65);
    assert_eq!(tuning.replicas.block_versions, 50_000);
    assert_eq!(tuning.replicas.copied_block_versions, 7);
    assert_eq!(tuning.shelf.longest_log, 10_500_000);
    assert_eq!(tuning.replicas.range_seconds, 2.0);
    assert_eq!(tuning.files.least_wait_seconds, 1.0);
    assert!(chosen.refused.is_empty() && chosen.idle().is_empty());
}

#[test]
fn knobs_for_the_store_are_understood() {
    let chosen = chosen(&[
        ["blobstore_write_requests_per_second", "5"],
        ["blobstore_global_connection_pool", "true"],
        ["http_verbose_level", "3"],
        ["backup_container_local_allow_relative_path", "true"],
    ]);
    let tuning = Tuning::from(&chosen);
    assert_eq!(tuning.store.defaults[Knob::WriteRequestsPerSecond], 5);
    assert_eq!(tuning.store.defaults[Knob::GlobalConnectionPool], 1);
    assert_eq!(tuning.wire.verbosity, Verbosity::Everything);
    assert_eq!(tuning.relative_paths, RelativePaths::Allowed);
}

#[test]
fn every_knob_without_effect_is_told() {
    let chosen = chosen(&[
        ["nonsense", "1"],
        ["backup_tasks_per_agent", "soon"],
        ["max_trace_field_length", "5"],
    ]);
    let tuning = Tuning::from(&chosen);
    assert_eq!(tuning.office.tasks, 10);
    let misformed = Remark::Misformed {
        name: "backup_tasks_per_agent".to_owned(),
        value: "soon".to_owned(),
    };
    assert_eq!(
        chosen.refused,
        [Remark::Unknown("nonsense".to_owned()), misformed]
    );
    assert_eq!(
        chosen.idle(),
        [Remark::Idle("max_trace_field_length".to_owned())]
    );
}
