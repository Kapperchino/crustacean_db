use crustacean_ratekeeper::{
    recoveries::Recoveries,
    world::Service::{Accepting, Recovering},
};

#[test]
fn the_first_recovery_lasts_until_commits_are_accepted() {
    let mut recoveries = Recoveries::new(Recovering, 10.0);
    assert_eq!(recoveries.duration_since(0, 14.0), 4.0);
    recoveries.learn_version(500);
    assert_eq!(recoveries.duration_since(500, 14.0), 4.0);
    assert_eq!(recoveries.duration_since(501, 14.0), 0.0);
    recoveries.turn_to(Accepting, 500, 16.0);
    assert_eq!(recoveries.duration_since(0, 100.0), 6.0);
}

#[test]
fn recoveries_at_one_version_add_up() {
    let mut recoveries = Recoveries::new(Accepting, 0.0);
    recoveries.turn_to(Recovering, 500, 10.0);
    recoveries.turn_to(Accepting, 500, 13.0);
    recoveries.turn_to(Recovering, 500, 20.0);
    assert_eq!(recoveries.duration_since(0, 22.0), 5.0);
    recoveries.turn_to(Accepting, 500, 24.0);
    recoveries.turn_to(Recovering, 900, 30.0);
    recoveries.turn_to(Accepting, 900, 31.0);
    assert_eq!(recoveries.duration_since(500, 50.0), 8.0);
    assert_eq!(recoveries.duration_since(501, 50.0), 1.0);
}

#[test]
fn only_the_latest_recoveries_are_kept() {
    let mut recoveries = Recoveries::new(Accepting, 0.0);
    (1..=5).for_each(|number| {
        let start = 10.0 * number as f64;
        recoveries.turn_to(Recovering, number, start);
        recoveries.turn_to(Accepting, number, start + 1.0);
    });
    recoveries.keep_latest(2.0);
    assert_eq!(recoveries.duration_since(0, 100.0), 2.0);
}
