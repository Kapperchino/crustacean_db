mod land;

use bytes::Bytes;
use crustacean_backup::database::Transaction;
use crustacean_core::error::ErrorCode;
use crustacean_metacluster::{
    cluster::ClusterState,
    context::{Context, Reception, Welcome},
    metadata::cluster_entry,
    office::{Link, Membership, Office, Standing},
};
use crustacean_runtime::fault::Fault;
use crustacean_tenancy::{
    deed::Candour,
    kind::REGISTRATION,
    registration::{ClusterKind, Registration},
};
use futures::executor::block_on;
use land::{EAST, Land, METACLUSTER, id, text};

const STRICT: Welcome = Welcome {
    disconnected: Reception::Refused,
    mismatched: Reception::Refused,
};

fn code(outcome: Result<(), Fault>) -> ErrorCode {
    outcome.expect_err("a refusal").code
}

fn manage(land: &Land) -> Result<(), Fault> {
    let context = Context::from(land.clone());
    block_on(context.manage(async |transaction| transaction.set(b"done", b"yes")))
}

fn reach(land: &Land, welcome: Welcome) -> Result<(), Fault> {
    let context = Context::from(land.clone());
    block_on(context.reach(welcome, async |transaction| {
        transaction.set(b"done", b"yes")
    }))
}

fn aimed() -> Land {
    let land = Land::founded();
    land.aim("east");
    land
}

fn standing(land: &Land) -> Standing {
    land.standing().expect("a standing")
}

#[test]
fn a_management_transaction_learns_the_metacluster() {
    let land = Land::founded();
    manage(&land).unwrap();
    let registration = standing(&land).registration.unwrap();
    assert_eq!(
        registration,
        Registration::of_management(text("meta"), METACLUSTER)
    );
    assert_eq!(land.management().row(b"done"), Some(text("yes")));
    assert_eq!(land.opened(), 0);
}

#[test]
fn a_named_cluster_is_loaded_and_opened_once() {
    let land = aimed();
    manage(&land).unwrap();
    manage(&land).unwrap();
    let standing = standing(&land);
    assert_eq!(standing.registration.unwrap().kind, ClusterKind::Data);
    assert_eq!(standing.cluster.unwrap().entry.id, EAST);
    assert_eq!(standing.link, Link::Open);
    assert_eq!(land.opened(), 1);
}

#[test]
fn a_refused_commit_is_tried_again_with_the_same_choice() {
    let land = aimed();
    land.refuse_commits(2);
    land.misbehave(1);
    manage(&land).unwrap();
    assert_eq!(
        land.candour(),
        [Candour::Deceptive, Candour::Honest, Candour::Honest]
    );
    assert_eq!(standing(&land).cluster_name, Some(text("east")));
}

#[test]
fn a_choice_made_in_the_transaction_is_forgotten_on_retry() {
    let land = Land::founded();
    land.refuse_commits(1);
    let context = Context::from(land.clone());
    block_on(context.manage(async |transaction| context.choose(transaction, text("east")).await))
        .unwrap();
    assert_eq!(standing(&land).cluster_name, Some(text("east")));
    assert_eq!(land.opened(), 2);
}

#[test]
fn a_cluster_that_is_no_management_cluster_is_refused() {
    let land = Land::founded();
    land.management().remove(REGISTRATION);
    assert_eq!(
        code(manage(&land)),
        ErrorCode::INVALID_METACLUSTER_OPERATION
    );
}

#[test]
fn another_metacluster_is_a_mismatch() {
    let land = Land::founded();
    manage(&land).unwrap();
    land.management()
        .register(Registration::of_management(text("meta"), id(9)));
    assert_eq!(code(manage(&land)), ErrorCode::METACLUSTER_MISMATCH);
}

#[test]
fn a_missing_or_replaced_cluster_was_removed() {
    let land = aimed();
    manage(&land).unwrap();
    land.store_cluster(id(10), ClusterState::Ready);
    assert_eq!(code(manage(&land)), ErrorCode::CLUSTER_REMOVED);
    land.management().remove(&cluster_entry(b"east"));
    assert_eq!(code(manage(&land)), ErrorCode::CLUSTER_REMOVED);
}

#[test]
fn a_cluster_must_be_ready_or_in_a_tolerated_state() {
    let refusals = [
        (ClusterState::Registering, ErrorCode::CLUSTER_NOT_FOUND),
        (ClusterState::Removing, ErrorCode::CLUSTER_REMOVED),
        (ClusterState::Restoring, ErrorCode::CLUSTER_RESTORING),
    ];
    refusals.into_iter().for_each(|(state, refusal)| {
        let land = aimed();
        land.store_cluster(EAST, state);
        assert_eq!(code(manage(&land)), refusal);
        land.tolerate(state);
        manage(&land).unwrap();
    });
}

#[test]
fn a_data_cluster_is_reached_after_the_management_cluster() {
    let land = aimed();
    assert!(reach(&land, STRICT).is_err());
    manage(&land).unwrap();
    reach(&land, STRICT).unwrap();
    assert_eq!(land.data().row(b"done"), Some(text("yes")));
}

#[test]
fn an_unregistered_data_cluster_is_reached_when_accepted() {
    let land = aimed();
    manage(&land).unwrap();
    land.data().remove(REGISTRATION);
    assert_eq!(code(reach(&land, STRICT)), ErrorCode::CLUSTER_REMOVED);
    let welcome = Welcome {
        disconnected: Reception::Accepted,
        ..STRICT
    };
    reach(&land, welcome).unwrap();
    assert_eq!(standing(&land).membership, Membership::Unregistered);
}

#[test]
fn a_data_cluster_of_another_metacluster_is_reached_when_accepted() {
    let land = aimed();
    manage(&land).unwrap();
    let other = Registration::of_management(text("other"), id(11));
    land.data()
        .register(other.clone().into_data_cluster(text("east"), EAST).unwrap());
    assert_eq!(code(reach(&land, STRICT)), ErrorCode::CLUSTER_REMOVED);
    let welcome = Welcome {
        mismatched: Reception::Accepted,
        ..STRICT
    };
    reach(&land, welcome).unwrap();
    land.data().register(other);
    assert_eq!(code(reach(&land, welcome)), ErrorCode::CLUSTER_REMOVED);
}

#[test]
fn a_restore_in_progress_keeps_others_away() {
    let land = aimed();
    manage(&land).unwrap();
    land.data()
        .put(b"\xff/metacluster/activeRestoreIds\x01east\0", Bytes::new());
    assert_eq!(code(reach(&land, STRICT)), ErrorCode::CLUSTER_RESTORING);
    land.tolerate(ClusterState::Restoring);
    reach(&land, STRICT).unwrap();
}
