use std::cmp::Ordering;

use crustacean_cluster_controller::{
    class::{Fitness, ProcessClass, Role},
    rating::Rating,
    worker::Health,
};

const FITNESS: [&str; 19] = [
    "6204666664666666666666666",
    "6241666660666666666666666",
    "4243460414444464644464444",
    "4243464414444464640464444",
    "4243464014444464644464444",
    "4243064414444464644464444",
    "4243464414404464644464444",
    "4243363314034464643464444",
    "4244464314444064644464444",
    "4244464314444460644464444",
    "4244464314444464644464044",
    "4244464314444464644064444",
    "6666666666666666666606666",
    "6666666316666666666636666",
    "6666666666666666066666666",
    "4243464614414464404464444",
    "4244464314444464644460444",
    "6666666666666666666666666",
    "6666666666666666666666666",
];

#[test]
fn every_class_has_the_fitness_of_the_cpp_table() {
    FITNESS.iter().zip(0..).for_each(|(row, role)| {
        let actual: String = (-1..24)
            .map(|class| {
                let fitness = ProcessClass::from(class).fitness(Role::from(role)) as u8;
                char::from(b'0' + fitness)
            })
            .collect();
        assert_eq!(*row, actual, "role {role}");
    });
}

fn ratings(role: Role) -> Vec<Rating> {
    let fitness = [Fitness::Good, Fitness::Unset, Fitness::Never];
    let healths = [Health::Sound, Health::Degraded];
    (0..108)
        .map(|index| Rating {
            role,
            worst: fitness[index % 3],
            used: 1 + (index / 3 % 3) as i32,
            count: 1 + (index / 9 % 2) as i32,
            health: healths[index / 18 % 2],
            best: fitness[index / 36 % 3],
        })
        .collect()
}

#[test]
fn ratings_are_totally_ordered() {
    [Role::Log, Role::CommitProxy].into_iter().for_each(|role| {
        let ratings = ratings(role);
        ratings.iter().for_each(|first| {
            ratings.iter().for_each(|second| {
                let order = first.compare(second);
                assert_eq!(order, second.compare(first).reverse());
                ratings
                    .iter()
                    .filter(|third| second.compare(third) == order)
                    .for_each(|third| assert_eq!(first.compare(third), order));
            });
        });
    });
}

#[test]
fn more_workers_beat_fewer_of_the_same_fitness() {
    let rating = |count| Rating::expected(Role::Resolver, Fitness::Good, count);
    assert_eq!(rating(3).compare(&rating(2)), Ordering::Less);
    assert!(rating(3).is_missed_by(&rating(2)));
    assert!(!rating(2).is_missed_by(&rating(3)));
}
