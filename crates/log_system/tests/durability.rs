mod dice;

use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_log_system::{
    durability::{Conclusion, Durable, Inquest, Locked, Redundancy, Reply},
    policy::Policy,
    roster::{Attributes, Roster},
};
use dice::Dice;

struct Logs {
    roster: Roster,
    redundancy: Redundancy,
    received: Vec<Version>,
    acknowledged: Version,
}

impl Logs {
    fn after_random_pushes(dice: &mut Dice) -> Self {
        let replication = 1 + dice.below(4);
        let servers = replication + dice.below(4);
        let anti_quorum = dice.below(replication);
        let zones = replication + dice.below(servers + 1 - replication);
        let attributes: Vec<Attributes> = (0..servers)
            .map(|server| {
                let zone = Bytes::from(format!("zone{}", server % zones));
                [(Bytes::from_static(Attributes::ZONE), Some(zone))]
                    .into_iter()
                    .collect()
            })
            .collect();
        let policy = Policy::across(replication, Attributes::ZONE, Policy::One);
        let received: Vec<Version> = (0..servers)
            .map(|_| Version(10 * (1 + dice.below(6) as i64)))
            .collect();
        let mut newest_first = received.clone();
        newest_first.sort_unstable_by(|a, b| b.cmp(a));
        Self {
            roster: Roster::new(policy, &attributes),
            redundancy: Redundancy::new(servers, replication, anti_quorum),
            acknowledged: newest_first[servers - anti_quorum - 1],
            received,
        }
    }

    fn replies(&self, dice: &mut Dice) -> Vec<Reply> {
        let odds = 2 + dice.below(5);
        self.received
            .iter()
            .map(|end| match dice.below(odds) {
                0 => Reply::Silent,
                _ => Reply::Locked(Locked {
                    end: *end,
                    known_committed: Version(dice.below(self.acknowledged.0 as usize + 1) as i64),
                }),
            })
            .collect()
    }

    fn conclude(
        &self,
        replies: &[Reply],
        previous_end: Option<Version>,
        dice: &mut Dice,
    ) -> Conclusion {
        let inquest = Inquest {
            roster: &self.roster,
            redundancy: self.redundancy,
            replies,
            epoch_end: Version(i64::MAX),
        };
        inquest.conclude(previous_end, &mut |limit| dice.below(limit))
    }

    fn without_data_at(&self, replies: &[Reply], version: Version) -> Vec<usize> {
        (0..replies.len())
            .filter(|server| match replies[*server] {
                Reply::Silent => true,
                Reply::Locked(locked) => locked.end < version,
            })
            .collect()
    }
}

#[test]
fn recovery_keeps_every_acknowledged_commit_and_a_copy_of_all_its_data() {
    let decided = (0..20_000)
        .filter(|seed| {
            let mut dice = Dice::seeded(*seed);
            let logs = Logs::after_random_pushes(&mut dice);
            let replies = logs.replies(&mut dice);
            let durable = logs.conclude(&replies, None, &mut dice).durable;
            durable.iter().for_each(|durable| {
                assert!(durable.end >= logs.acknowledged, "seed {seed}");
                assert!(durable.known_committed <= durable.end, "seed {seed}");
                let useless = logs.without_data_at(&replies, durable.end);
                assert!(!logs.roster.satisfied_by(&useless), "seed {seed}");
            });
            durable.is_some()
        })
        .count();
    assert!((5_000..19_000).contains(&decided), "{decided} decided");
}

#[test]
fn recovery_waits_exactly_when_a_replica_set_could_be_hidden() {
    (0..20_000).for_each(|seed| {
        let mut dice = Dice::seeded(seed);
        let logs = Logs::after_random_pushes(&mut dice);
        let replies = logs.replies(&mut dice);
        let answered = replies.iter().all(|reply| *reply != Reply::Silent);
        let conclusion = logs.conclude(&replies, None, &mut dice);
        if answered {
            assert!(conclusion.durable.is_some(), "seed {seed}");
        }
        let silent = logs.without_data_at(&replies, Version(0));
        if logs.roster.satisfied_by(&silent) {
            assert_eq!(conclusion.durable, None, "seed {seed}");
        }
    });
}

#[test]
fn a_later_conclusion_is_drawn_only_from_an_earlier_end() {
    let policy = Policy::across(2, Attributes::ZONE, Policy::One);
    let attributes = ["a", "b", "c"].map(|zone| -> Attributes {
        [(
            Bytes::from_static(Attributes::ZONE),
            Some(Bytes::from(zone)),
        )]
        .into_iter()
        .collect()
    });
    let logs = Logs {
        roster: Roster::new(policy, &attributes),
        redundancy: Redundancy::new(3, 2, 0),
        received: vec![Version(30), Version(20), Version(10)],
        acknowledged: Version(10),
    };
    let locked = |end| {
        Reply::Locked(Locked {
            end: Version(end),
            known_committed: Version(25),
        })
    };
    let mut dice = Dice::seeded(1);
    let first = logs.conclude(&[locked(30), locked(20), Reply::Silent], None, &mut dice);
    let expected = Durable {
        known_committed: Version(20),
        end: Version(20),
    };
    assert_eq!(first.durable, Some(expected));
    let all = [locked(30), locked(20), locked(10)];
    let unchanged = logs.conclude(&all, Some(Version(20)), &mut dice);
    assert_eq!(unchanged.durable, None);
    let failed = logs.conclude(
        &[Reply::Silent, locked(20), locked(10)],
        Some(Version(20)),
        &mut dice,
    );
    assert_eq!(failed.durable.map(|durable| durable.end), Some(Version(10)));
}
