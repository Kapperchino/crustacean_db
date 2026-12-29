use crustacean_shard_movement::{
    distribution_switch::{Answer, Distribution, Request},
    identity::Id,
};

#[test]
fn only_the_snapshot_that_stopped_the_distribution_starts_it_again() {
    let (first, second) = (Id([1, 1]), Id([2, 2]));
    let mut distribution = Distribution::On;
    assert_eq!(distribution.switch(Request::TurnOn, first), Answer::Refused);
    assert_eq!(
        distribution.switch(Request::TurnOff, first),
        Answer::Switched
    );
    assert_eq!(
        distribution.switch(Request::TurnOff, second),
        Answer::Refused
    );
    assert_eq!(
        distribution.switch(Request::TurnOn, second),
        Answer::Refused
    );
    assert_eq!(distribution, Distribution::OffFor(first));
    assert_eq!(
        distribution.switch(Request::TurnOn, first),
        Answer::Switched
    );
    assert_eq!(distribution, Distribution::On);
}
