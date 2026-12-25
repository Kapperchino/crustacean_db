use crustacean_shard_teams::{
    recruiting::{
        Address, Assignment, Crowd, Exclusions, Held, Occupation, Resident, Response, Twins,
    },
    tracker::Answer,
};

fn address(low: u64, port: i64) -> Address {
    Address {
        family: 0,
        high: 0,
        low,
        port,
    }
}

fn resident(low: u64, occupation: Occupation) -> Resident {
    Resident {
        address: address(low, 1),
        occupation,
    }
}

const QUIET: Twins = Twins {
    missing: 0,
    existing: 0,
    recruiting: Answer::No,
    none_healthy: Answer::No,
};

#[test]
fn exclusions_are_sorted_and_free_of_duplicates() {
    let residents = [
        resident(9, Occupation::Blocking),
        resident(2, Occupation::Blocking),
        resident(9, Occupation::Blocking),
        resident(5, Occupation::Ignored),
    ];
    let sixth = Address {
        family: 1,
        ..address(0, 0)
    };
    let exclusions = Exclusions::new(&residents, &[sixth, address(2, 0), address(9, 1)]);
    let expected = [address(2, 0), address(2, 1), address(9, 1), sixth];
    assert_eq!(
        exclusions.addresses.into_iter().collect::<Vec<_>>(),
        expected
    );
    assert_eq!(exclusions.crowded, []);
}

#[test]
fn an_address_with_three_ignored_servers_is_too_crowded() {
    let residents = [
        [resident(7, Occupation::Ignored); 3].as_slice(),
        [resident(3, Occupation::Ignored); 2].as_slice(),
    ]
    .concat();
    let exclusions = Exclusions::new(&residents, &[]);
    let crowd = Crowd {
        address: address(7, 1),
        ignored: 3,
    };
    assert_eq!(exclusions.crowded, [crowd]);
    assert!(exclusions.addresses.contains(&address(7, 1)));
    assert!(!exclusions.addresses.contains(&address(3, 1)));
}

#[test]
fn a_candidate_starts_a_pair_joins_one_or_serves_alone() {
    let wanted = Twins {
        missing: 1,
        ..QUIET
    };
    assert_eq!(wanted.assign(Answer::Yes, Held::Nothing), Assignment::Hold);
    assert_eq!(wanted.assign(Answer::No, Held::Nothing), Assignment::Alone);
    assert_eq!(wanted.assign(Answer::Yes, Held::Here), Assignment::Pair);
    assert_eq!(QUIET.assign(Answer::No, Held::Here), Assignment::Pair);
    assert_eq!(
        wanted.assign(Answer::Yes, Held::Elsewhere),
        Assignment::Alone
    );
    assert_eq!(QUIET.assign(Answer::Yes, Held::Nothing), Assignment::Alone);
}

#[test]
fn every_audit_matches_the_original_rules() {
    let answers = [Answer::No, Answer::Yes];
    for missing in -3..=3 {
        for existing in 0..4 {
            for recruiting in answers {
                for none_healthy in answers {
                    let twins = Twins {
                        missing,
                        existing,
                        recruiting,
                        none_healthy,
                    };
                    let [recruits, lost] = [recruiting, none_healthy].map(|it| it == Answer::Yes);
                    let kills = (-missing).max(i64::from(lost)).min(existing as i64);
                    let cancels = recruits && (missing < 0 || lost);
                    let expected = match (cancels, kills, recruits) {
                        (true, ..) => Response::Cancel,
                        (false, 1.., _) => Response::Kill,
                        (false, _, true) => Response::Recheck,
                        (false, _, false) => Response::Rest,
                    };
                    assert_eq!(twins.audit().response, expected, "{twins:?}");
                    assert_eq!(twins.audit().kills as i64, kills, "{twins:?}");
                    let needed = (missing < 0 || lost) && (recruits || (lost && existing > 0));
                    assert_eq!(twins.needs_audit() == Answer::Yes, needed, "{twins:?}");
                    let alarmed = lost && (recruits || existing > 0);
                    let answer = twins.needs_audit_when_unhealthy();
                    assert_eq!(answer == Answer::Yes, alarmed, "{twins:?}");
                }
            }
        }
    }
}
