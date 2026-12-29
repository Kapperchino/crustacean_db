use crustacean_core::version::Version;
use crustacean_log::{
    following::{Commits, Lineage, Recruitment, Sighting, View},
    recruit::{Commission, Inheritance, Place, Route},
    rejoining::{Listing, Phase, Primacy, Roll, Standing},
};
use itertools::iproduct;

#[test]
fn a_log_is_displaced_and_superseded_like_upstream() {
    let primacies = [Primacy::Primary, Primacy::Remote];
    let listings = [Listing::Listed, Listing::Missing];
    let phases = [Phase::Uninitialized, Phase::Recovering, Phase::Recovered];
    iproduct!(primacies, listings, phases, 1..=3).for_each(
        |(primacy, listing, phase, published)| {
            let recruited = 2;
            let is_open = phase != Phase::Uninitialized;
            let is_past = match primacy {
                Primacy::Primary => published >= recruited && is_open,
                Primacy::Remote => {
                    (published > recruited && is_open)
                        || (published == recruited && phase == Phase::Recovered)
                }
            };
            let expected = match (
                listing == Listing::Missing && is_past,
                published > recruited,
            ) {
                (true, _) => Standing::Displaced,
                (false, true) => Standing::Superseded,
                (false, false) => Standing::Current,
            };
            let roll = Roll {
                primacy,
                listing,
                phase,
                recruited,
                published,
            };
            assert_eq!(Standing::from(roll), expected, "{roll:?}");
        },
    );
}

#[test]
fn a_log_recovers_by_the_route_upstream_takes() {
    let primacies = [Primacy::Primary, Primacy::Remote];
    let places = [Place::Region, Place::Satellite];
    let commissions = [Commission::Open, Commission::Stopped];
    iproduct!(primacies, places, commissions, 0..2, 0..2, 4..=6).for_each(
        |(primacy, place, commission, source_routers, wanted_tags, unrecovered)| {
            let recovers = (primacy == Primacy::Primary || source_routers == 0)
                && commission == Commission::Open
                && unrecovered <= 5;
            let through_routers = source_routers > 0 && place != Place::Satellite;
            let expected = recovers.then_some(match (through_routers, wanted_tags > 0) {
                (true, _) => Route::Routers,
                (false, true) => Route::Logs,
                (false, false) => Route::Nothing,
            });
            let inheritance = Inheritance {
                primacy,
                place,
                commission,
                source_routers,
                wanted_tags,
                unrecovered_before: Version(unrecovered),
                recover_at: Version(5),
                known_committed: Version(3),
            };
            assert_eq!(inheritance.route(), expected, "{inheritance:?}");
        },
    );
}

#[test]
fn a_recovering_log_follows_the_log_system_it_comes_from() {
    let view = |recruitment, lineage, commits| {
        View::from(Sighting {
            recruitment,
            lineage,
            commits,
        })
    };
    let ours = Recruitment::Ours;
    assert_eq!(
        view(Recruitment::Another, Lineage::Next, Commits::Accepted),
        View::Nothing
    );
    assert_eq!(
        view(ours, Lineage::Next, Commits::Awaited),
        View::OldGenerations
    );
    assert_eq!(
        view(ours, Lineage::Same, Commits::Accepted),
        View::SourceGeneration
    );
    assert_eq!(
        view(ours, Lineage::Distant, Commits::Accepted),
        View::CurrentGeneration
    );
    assert_eq!(
        view(ours, Lineage::Distant, Commits::Awaited),
        View::Nothing
    );
}
