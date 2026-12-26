use crustacean_core::error::ErrorCode;
use crustacean_grv_proxy::{
    client_settings::SettingsVersion,
    distributor::{Distributor, Event, Move},
    tenure::{Ending, Listing, Standing},
};

#[test]
fn the_distributor_is_asked_again_after_answers_and_timeouts() {
    let cases = [
        (Event::Changed(Distributor::Present), Move::AskAtOnce),
        (Event::Changed(Distributor::Absent), Move::Idle),
        (Event::Due(Distributor::Present), Move::Ask),
        (Event::Due(Distributor::Absent), Move::Idle),
        (Event::Measured, Move::AskLater),
        (Event::Failed(ErrorCode::DD_NOT_FOUND), Move::AskLater),
        (Event::Failed(ErrorCode::OPERATION_CANCELLED), Move::Fail),
    ];
    cases
        .into_iter()
        .for_each(|(event, next)| assert_eq!(Move::after(event), next));
}

#[test]
fn a_proxy_is_removed_only_by_its_own_or_a_later_recovery() {
    assert_eq!(Standing::of(5, 4, Listing::Missing), Standing::Serving);
    assert_eq!(Standing::of(5, 5, Listing::Missing), Standing::Removed);
    assert_eq!(Standing::of(5, 6, Listing::Listed), Standing::Serving);
    assert_eq!(Ending::from(ErrorCode::MASTER_FAILED), Ending::Expected);
    assert_eq!(Ending::from(ErrorCode::TIMED_OUT), Ending::Unexpected);
}

#[test]
fn settings_are_served_up_to_the_stored_version() {
    let held = SettingsVersion::default().refreshed(Some(7i64.to_be_bytes()));
    assert_eq!(held.refreshed(None), held);
    assert_eq!(held.serve(SettingsVersion(7)), Ok(held));
    assert_eq!(
        held.serve(SettingsVersion(8)),
        Err(ErrorCode::FUTURE_VERSION)
    );
}
