mod bench;

use bench::Bench;
use crustacean_cluster_controller::epoch::{Backlog, Network, Pace, Succession, Tolerance};
use crustacean_core::version::Version;
use crustacean_runtime::host::Setting;
use futures::FutureExt;

const TOLERANCE: Tolerance = Tolerance {
    overridden: 0.0,
    stopping: 100.0,
    slowing: 70.0,
    seconds_each: 60.0,
    calming: 50.0,
};

fn backlog(old_generations: usize) -> Backlog {
    Backlog {
        old_generations,
        tolerance: TOLERANCE,
    }
}

#[test]
fn recovery_slows_and_then_stops() {
    [
        (0, Pace::Unhindered),
        (70, Pace::Unhindered),
        (71, Pace::Delayed { seconds: 60.0 }),
        (99, Pace::Delayed { seconds: 1740.0 }),
        (100, Pace::Stopped),
        (400, Pace::Stopped),
    ]
    .into_iter()
    .for_each(|(generations, pace)| assert_eq!(backlog(generations).pace(), pace));
}

#[test]
fn an_override_lets_recovery_resume() {
    let tolerance = Tolerance {
        overridden: 150.0,
        ..TOLERANCE
    };
    let pace = |old_generations| {
        Backlog {
            old_generations,
            tolerance,
        }
        .pace()
    };
    assert_eq!(pace(150), Pace::Unhindered);
    assert_eq!(pace(151), Pace::Stopped);
}

#[test]
fn only_a_simulated_network_is_calmed() {
    assert_eq!(backlog(50).network(Setting::Simulated), Network::Unreliable);
    assert_eq!(backlog(51).network(Setting::Simulated), Network::Calmed);
    assert_eq!(backlog(51).network(Setting::Real), Network::Unreliable);
}

#[test]
fn a_stopped_recovery_never_proceeds() {
    let host = Bench::seeded(7, Setting::Simulated).resting(5);
    assert_eq!(backlog(100).hold(host.clone()).now_or_never(), None);
    let held = backlog(80).hold(host.clone()).now_or_never();
    assert_eq!(held, Some(Ok(Network::Calmed)));
    let unhindered = backlog(3).hold(host).now_or_never();
    assert_eq!(unhindered, Some(Ok(Network::Unreliable)));
}

#[test]
fn a_new_epoch_starts_above_everything_readable() {
    (0..500).for_each(|seed| {
        let host = Bench::seeded(seed, Setting::Simulated);
        let end = 1 + (host.draw() % 1_000_000_000) as i64;
        let floor = (host.draw() % 2_000_000_000) as i64 - 1;
        let gap = 100_000_000;
        let Version(first) = Succession {
            previous_end: Version(end),
            gap,
            floor: Version(floor),
        }
        .first_version(&host);
        assert!(first >= end + gap && first >= floor);
        assert!(first < floor.max(end + gap) + 10_000_000);
    });
}

#[test]
fn an_empty_database_starts_at_one() {
    let host = Bench::seeded(1, Setting::Simulated);
    let first = Succession {
        previous_end: Version(0),
        gap: 100_000_000,
        floor: Version(5_000),
    }
    .first_version(&host);
    assert_eq!(first, Version(1));
}
