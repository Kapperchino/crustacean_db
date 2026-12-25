mod bench;

use bench::Bench;
use crustacean_cluster_controller::{
    class::ProcessClass,
    precedence::{Preference, Proposal, Sequence},
    registration::{
        Acquaintance, Arrival, ClassChoice, ClassDirectory, ClassSource, Generation, Reception,
        Record, Residence, Seat,
    },
    worker::WorkerId,
};
use crustacean_runtime::host::Setting;

fn record(worker: u64, generation: i64) -> Record {
    Record {
        worker: WorkerId([worker, 0]),
        generation: Generation(generation),
    }
}

#[test]
fn only_an_older_registration_of_the_same_worker_is_outdated() {
    let newcomer = record(1, 5);
    [
        (None, Acquaintance::Stranger),
        (Some(record(2, 9)), Acquaintance::Successor),
        (Some(record(1, 5)), Acquaintance::Current),
        (Some(record(1, 4)), Acquaintance::Current),
        (Some(record(1, 6)), Acquaintance::Outdated),
    ]
    .into_iter()
    .for_each(|(known, expected)| assert_eq!(newcomer.acquaintance(known), expected));
}

#[test]
fn the_database_overrules_the_class_a_process_started_with() {
    let choice =
        |directory: ClassDirectory, initial| directory.choice(Acquaintance::Stranger, initial);
    let database = ClassDirectory::Listed(ClassSource::Database);
    let process = ClassDirectory::Listed(ClassSource::Process);
    assert_eq!(choice(database, ProcessClass::Log), ClassChoice::Listed);
    assert_eq!(choice(process, ProcessClass::Log), ClassChoice::Initial);
    assert_eq!(choice(process, ProcessClass::Unset), ClassChoice::Listed);
    let unlisted = ClassDirectory::Unlisted;
    assert_eq!(choice(unlisted, ProcessClass::Unset), ClassChoice::Initial);
    let unread = ClassDirectory::Unread;
    assert_eq!(choice(unread, ProcessClass::Log), ClassChoice::Requested);
    let outdated = database.choice(Acquaintance::Outdated, ProcessClass::Log);
    assert_eq!(outdated, ClassChoice::Requested);
}

#[test]
fn newcomers_learn_what_their_peers_were_told() {
    let preference = |name: &str| Preference([Some(name.as_bytes().to_vec())].into());
    let proposal = |sequence, name| Proposal {
        sequence,
        preference: Some(preference(name)),
    };
    let adopted = proposal(Sequence::OthersFirst, "old");
    let told = |seat: Seat, sequence| {
        let proposed = proposal(sequence, "new");
        seat.preference(&proposed, &adopted).cloned()
    };
    let (old, new) = (Some(preference("old")), Some(preference("new")));
    assert_eq!(told(Seat::Controller, Sequence::ControllerFirst), new);
    assert_eq!(told(Seat::Other, Sequence::ControllerFirst), old);
    assert_eq!(told(Seat::Controller, Sequence::OthersFirst), old);
    assert_eq!(told(Seat::Other, Sequence::OthersFirst), new);
}

#[test]
fn at_most_one_singleton_holds_an_office() {
    let host = Bench::seeded(11, Setting::Simulated);
    let someone = || WorkerId([host.draw() % 3, 0]);
    let perhaps = || (!host.draw().is_multiple_of(3)).then(someone);
    (0..5_000).for_each(|_| {
        let arrival = Arrival {
            newcomer: someone(),
            residence: match host.draw() % 4 {
                0 => Residence::Abroad,
                _ => Residence::Home,
            },
            recruit: perhaps(),
            incumbent: perhaps(),
        };
        let recruited = arrival.recruit.map(|recruit| recruit == arrival.newcomer);
        let unwelcome = arrival.residence == Residence::Abroad || recruited == Some(false);
        let expected = match (unwelcome, arrival.recruit, arrival.incumbent) {
            (true, _, _) => Reception::TurnedAway,
            (false, Some(_), _) => Reception::Expected,
            (false, None, None) => Reception::Seated,
            (false, None, Some(other)) if other == arrival.newcomer => Reception::AlreadySeated,
            (false, None, Some(_)) => Reception::Superseding,
        };
        assert_eq!(arrival.reception(), expected);
    });
}
