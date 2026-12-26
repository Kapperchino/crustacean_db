use bytes::Bytes;
use crustacean_management::automatic::{
    Class, Duty, Extent, Facts, Origin, Placement, Plan, Process, Wish, suggest,
};

fn class(duty: Duty, origin: Origin) -> Class {
    Class { duty, origin }
}

fn cluster(machines: usize, each: usize, class_of: impl Fn(usize) -> Class) -> Facts {
    Facts {
        replication: "triple".into(),
        machines: machines as i32,
        datacenters: 1,
        processes: (0..machines * each)
            .map(|index| Process {
                machine: Bytes::from(format!("m{:02}", index / each)),
                class: class_of(index),
            })
            .collect(),
        resolvers: Wish::Automatic(1),
        commit_proxies: Wish::Automatic(3),
        grv_proxies: Wish::Automatic(1),
        logs: Wish::Automatic(3),
    }
}

fn free(_: usize) -> Class {
    class(Duty::Unset, Origin::CommandLine)
}

#[test]
fn whole_machines_join_until_logs_and_processes_suffice() {
    let suggestion = suggest(&cluster(16, 2, free)).expect("a suggestion");
    assert_eq!(
        suggestion.placements,
        (0..8).map(Placement::Transaction).collect::<Vec<_>>()
    );
    let logs = Plan {
        old: 3,
        automatic: 4,
        desired: 4,
    };
    assert_eq!(suggestion.logs, logs);
    let (cluster, after) = (
        Extent {
            processes: 32,
            machines: 16,
        },
        Extent {
            processes: 8,
            machines: 4,
        },
    );
    assert_eq!((suggestion.cluster, suggestion.after), (cluster, after));
}

#[test]
fn automatic_classes_are_released_before_they_are_given_again() {
    let facts = cluster(16, 2, |index| match index {
        31 => class(Duty::Transaction, Origin::Automatic),
        30 => class(Duty::Log, Origin::CommandLine),
        0 => class(Duty::Storage, Origin::CommandLine),
        _ => free(index),
    });
    let suggestion = suggest(&facts).expect("a suggestion");
    let joined = [31, 2, 3, 4, 5, 6, 7].map(Placement::Transaction);
    assert_eq!(suggestion.placements[0], Placement::Released(31));
    assert_eq!(suggestion.placements[1..], joined);
    let before = Extent {
        processes: 2,
        machines: 1,
    };
    assert_eq!(suggestion.before, before);
}

#[test]
fn unsuitable_clusters_get_no_suggestion() {
    let good = cluster(16, 2, free);
    let distant = Facts {
        datacenters: 2,
        ..good.clone()
    };
    let unknown = Facts {
        replication: "one_satellite".into(),
        ..good.clone()
    };
    let greedy = Facts {
        logs: Wish::Fixed(11),
        ..good
    };
    let refused = [
        distant,
        unknown,
        greedy,
        cluster(3, 3, free),
        cluster(4, 3, free),
    ];
    assert!(refused.iter().all(|facts| suggest(facts).is_none()));
}
