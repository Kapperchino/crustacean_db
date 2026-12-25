mod dice;

use bytes::Bytes;
use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log_system::{
    durability::Durable,
    ending::{Ending, Recruiter, Stage, extra_locks, router_stages},
    history::{Generation, History, LogFormat, LogSet, Reach, Status},
    inheritance::{Heir, Layout, StateTags, Succession},
    placement::{Placement, Realm},
    policy::Policy,
    roster::Attributes,
    satellite::SatelliteTeams,
    takeover::{Assessment, Kept, Origin, Reduced, Region, Site},
};
use dice::Dice;

fn region(locality: i8, reach: Reach, start: i64, site: Site) -> Region {
    Region {
        locality: Locality(locality),
        reach,
        start: Version(start),
        site,
    }
}

fn epoch(primary: i8, start: i64) -> Vec<Region> {
    let site = |locality| match locality {
        1 => Site::Here,
        _ => Site::Elsewhere,
    };
    let remote = 1 - primary;
    vec![
        region(primary, Reach::Local, start, site(primary)),
        region(-5, Reach::Local, start, Site::Elsewhere),
        region(remote, Reach::Remote, start - 5, site(remote)),
    ]
}

#[test]
fn a_takeover_promotes_the_surviving_region_in_every_generation() {
    let alone = vec![region(1, Reach::Local, 50, Site::Here)];
    let assessment = Assessment::of(&[epoch(0, 200), epoch(1, 100), alone]);
    let reduced = |generation, set, begin, end| {
        Kept::Reduced(Reduced {
            origin: Origin { generation, set },
            begin: Version(begin),
            end: Version(end),
        })
    };
    assert_eq!(assessment.lost, Some(Locality(0)));
    let takeover = assessment.takeover.expect("the remote region survives");
    assert_eq!(takeover.region, Locality(1));
    assert_eq!(
        takeover.latest,
        Origin {
            generation: 0,
            set: 2
        }
    );
    assert_eq!(takeover.old, [reduced(1, 0, 100, 195), Kept::Whole(2)]);
    assert_eq!(assessment.removed, 0);
}

#[test]
fn a_takeover_searches_older_generations_and_drops_those_without_the_region() {
    let only_lost = || vec![region(0, Reach::Local, 300, Site::Elsewhere)];
    let assessment = Assessment::of(&[only_lost(), only_lost(), epoch(0, 100), only_lost()]);
    let takeover = assessment.takeover.expect("an old generation survives");
    assert_eq!(
        takeover.latest,
        Origin {
            generation: 2,
            set: 2
        }
    );
    assert_eq!((takeover.old, assessment.removed), (Vec::new(), 3));
    let hopeless = Assessment::of(&[only_lost(), only_lost()]);
    assert_eq!((hopeless.takeover, hopeless.removed), (None, 1));
    let healthy = Assessment::of(&[epoch(1, 100), epoch(0, 50)]);
    assert_eq!(
        (healthy.lost, healthy.takeover, healthy.removed),
        (None, None, 0)
    );
}

fn durable(known_committed: i64, end: i64) -> Durable {
    Durable {
        known_committed: Version(known_committed),
        end: Version(end),
    }
}

#[test]
fn an_ending_only_ever_moves_to_an_earlier_version() {
    (0..5_000).for_each(|seed| {
        let mut dice = Dice::seeded(seed);
        let mut ending = Ending::default();
        (0..8).for_each(|_| {
            let sets: Vec<Durable> = (0..dice.below(4))
                .map(|_| {
                    let end = 1 + dice.below(100);
                    durable(dice.below(end + 1) as i64, end as i64)
                })
                .collect();
            let before = ending;
            let recovery = ending.revise(&sets);
            recovery.iter().for_each(|recovery| {
                assert!(before.end.is_none_or(|end| recovery.recover_at < end));
                assert!(recovery.known_committed <= recovery.recover_at);
                assert!(sets.iter().all(|set| set.end >= recovery.recover_at));
                assert_eq!(ending.end, Some(recovery.recover_at));
            });
            assert_eq!(recovery.is_some(), before.end != ending.end, "seed {seed}");
        });
    });
}

fn logs(locality: i8, reach: Reach, start: i64) -> LogSet<'static> {
    LogSet {
        locality: Locality(locality),
        reach,
        start: Version(start),
        format: LogFormat(6),
        placement: None,
        servers: &[],
        routers: &[],
        backups: &[],
    }
}

fn history(
    sets: Vec<LogSet<'static>>,
    old: Vec<(Vec<LogSet<'static>>, usize)>,
) -> History<'static> {
    History {
        sets,
        transaction_state_tags: 1,
        old: old
            .into_iter()
            .map(|(sets, router_tags)| Generation {
                sets,
                end: Version(0),
                router_tags,
                transaction_state_tags: 1,
            })
            .collect(),
        status: Status::Stopped,
        recover_at: None,
        recovered_at: None,
    }
}

#[test]
fn each_missing_locality_is_locked_once_until_the_logs_were_unpartitioned() {
    let local = |locality| logs(locality, Reach::Local, 0);
    let old = vec![
        (vec![local(0), local(1)], 1),
        (vec![local(1), local(2)], 1),
        (vec![local(3), local(-1), local(4)], 1),
        (vec![local(5)], 1),
    ];
    let locks = extra_locks(&history(vec![local(0)], old.clone()));
    let origins = [(1, 1), (2, 1), (3, 0)].map(|(generation, set)| Origin { generation, set });
    assert_eq!(locks, origins);
    assert_eq!(extra_locks(&history(vec![local(-1)], old)), []);
}

#[test]
fn routers_are_recruited_back_to_the_start_version() {
    let local = |start| vec![logs(0, Reach::Local, start)];
    let old = vec![
        (local(80), 2),
        (local(60), 2),
        (local(40), 2),
        (local(20), 0),
    ];
    let history = history(local(100), old);
    let stages = |start, recruiter| -> Vec<(usize, i64)> {
        router_stages(&history, Version(start), recruiter)
            .into_iter()
            .map(|Stage { generation, start }| (generation, start.0))
            .collect()
    };
    assert_eq!(
        stages(70, Recruiter::Primary),
        [(0, 100), (1, 80), (2, 70), (3, 70)]
    );
    assert_eq!(stages(30, Recruiter::Remote), [(1, 80), (2, 60), (3, 40)]);
}

fn placed(locality: Locality, count: usize) -> Placement {
    let servers: Vec<Attributes> = (0..count)
        .map(|zone| {
            let zone = Some(Bytes::from(zone.to_string()));
            [(Bytes::from_static(Attributes::ZONE), zone)]
                .into_iter()
                .collect()
        })
        .collect();
    let teams: SatelliteTeams = (0..40).map(|team| vec![team % count]).collect();
    let policy = Policy::across(2, Attributes::ZONE, Policy::One);
    Placement::new(Realm::new(locality, teams), policy, &servers)
}

#[test]
fn a_new_log_recovers_the_tags_it_will_be_asked_for() {
    (0..2_000).for_each(|seed| {
        let mut dice = Dice::seeded(seed);
        let servers = 2 + dice.below(5);
        let (old_router_tags, router_tags) = (dice.below(8), 1 + dice.below(8));
        let (inherited, current) = (1 + dice.below(8), 1 + dice.below(8));
        let succession = Succession {
            region: Locality(0),
            tags: (0..6)
                .map(|id| Tag {
                    locality: Locality(id % 2),
                    id: id as u16,
                })
                .collect(),
            old_router_tags,
            router_tags,
            state: Some(StateTags {
                inherited: vec![Layout::Single, Layout::Split(inherited)],
                current: Layout::Split(current),
            }),
        };
        let state = |id: usize| Tag {
            locality: Locality::TRANSACTION_STATE,
            id: id as u16,
        };
        let router = |id: usize| Tag {
            locality: Locality::LOG_ROUTER,
            id: id as u16,
        };
        let mut region = placed(Locality(0), servers);
        let shares = succession.recovered(Heir::Primary, servers, &mut region, &mut |limit| {
            dice.below(limit)
        });
        let holders = |shares: &[Vec<Tag>], tag: Tag| {
            shares.iter().filter(|share| share.contains(&tag)).count()
        };
        (0..inherited).for_each(|id| {
            let home = region.preferred(state(id % current));
            assert!(shares[home].contains(&state(id)), "seed {seed}");
            assert_eq!(holders(&shares, state(id)), 2, "seed {seed}");
        });
        (0..old_router_tags).for_each(|id| {
            assert!(shares[region.preferred(router(id))].contains(&router(id)));
            assert_eq!(holders(&shares, router(id)), 1, "seed {seed}");
        });
        let foreign = succession.tags[1];
        assert_eq!(holders(&shares, foreign), 0, "seed {seed}");
        assert_eq!(succession.stored(Heir::Primary).len(), 3 + current);

        let mut satellite = placed(Locality::SATELLITE, servers);
        let shares = succession.recovered(Heir::Satellite, servers, &mut satellite, &mut |_| 0);
        (0..old_router_tags).for_each(|id| {
            let home = satellite.preferred(router(id % router_tags));
            assert!(shares[home].contains(&router(id)), "seed {seed}");
        });
        assert_eq!(succession.stored(Heir::Satellite).len(), current);
        let remote = succession.recovered(Heir::Remote, servers, &mut region, &mut |_| 0);
        assert_eq!(remote.iter().all(Vec::is_empty), old_router_tags > 0);
    });
}
