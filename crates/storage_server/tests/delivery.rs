use crustacean_core::version::Version;
use crustacean_storage_server::{
    delivery::{Arrival, Delivery, Interest, Origin, Phase, Reader, Recipient, Scope},
    feed_copy::Custody,
};

fn arriving(phase: Phase) -> Recipient {
    Recipient::Arriving {
        phase,
        fetched: Version(10),
    }
}

#[test]
fn an_arriving_shard_treats_mutations_by_its_phase() {
    for (phase, expected) in [
        (Phase::AwaitsPrevious, Delivery::Discard),
        (Phase::Fetching, Delivery::Save),
        (Phase::FetchingFeeds, Delivery::Apply),
        (Phase::Waiting, Delivery::Apply),
    ] {
        let accept = |version| arriving(phase).accept(Scope::Key, Origin::Log, Version(version));
        assert_eq!(accept(10), Ok(Delivery::Skip));
        assert_eq!(accept(11), Ok(expected));
    }
}

#[test]
fn a_moving_shard_defers_the_log_until_it_is_served() {
    for (arrival, expected) in [
        (Arrival::Loading, Delivery::Defer),
        (Arrival::Replaying, Delivery::DeferInMemory),
        (Arrival::Served, Delivery::Apply),
        (Arrival::Abandoned, Delivery::Discard),
    ] {
        let accept = |origin| Recipient::MovingIn(arrival).accept(Scope::Key, origin, Version(1));
        assert_eq!(accept(Origin::Log), Ok(expected));
        assert_eq!(accept(Origin::Fetch), Ok(Delivery::Apply));
    }
}

#[test]
fn only_a_clear_may_reach_an_unassigned_shard() {
    let accept = |scope| Recipient::Unassigned.accept(scope, Origin::Log, Version(1));
    assert_eq!(accept(Scope::Range), Ok(Delivery::Skip));
    assert!(accept(Scope::Key).is_err());
}

#[test]
fn a_feed_wants_versions_between_its_ends() {
    let reader = |custody| Reader {
        emptied: Version(10),
        stopped: Version(20),
        custody,
    };
    for (version, expected) in [
        (10, Interest::Unwanted),
        (11, Interest::Wanted),
        (19, Interest::Wanted),
        (20, Interest::Unwanted),
    ] {
        assert_eq!(reader(Custody::Kept).interest(Version(version)), expected);
        assert_eq!(
            reader(Custody::Leaving).interest(Version(version)),
            Interest::Unwanted
        );
    }
}
