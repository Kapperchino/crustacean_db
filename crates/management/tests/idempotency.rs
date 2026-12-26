mod town;

use crustacean_backup::database::{Database, Dialect};
use crustacean_core::version::Version;
use crustacean_management::idempotency::{Notary, Stamp, Status, clean, status};
use futures::executor::block_on;
use town::Town;

const EXPIRED: &[u8] = b"\xff\x02/idmpExpiredVersion";

fn key(version: i64) -> Vec<u8> {
    [b"\xff\x02/idmp/", &version.to_be_bytes()[..], b"\0"].concat()
}

fn aged(ages: &[(i64, i64)]) -> Town {
    let town = Town::with(&[]);
    ages.iter().for_each(|(version, age)| {
        let value = [
            0x0FDB_00B0_7300_0000_i64.to_le_bytes(),
            (-age).to_le_bytes(),
        ];
        town.put(&key(*version), &value.concat());
    });
    town
}

fn cleaned(town: &Town, least_age: f64) -> Vec<i64> {
    let transaction = town.begin(Dialect::ReadsItsWrites);
    block_on(clean(town, &transaction, least_age)).expect("a clean database");
    (0..1000)
        .filter(|version| town.row(&key(*version)).is_some())
        .collect()
}

#[test]
fn only_old_ids_are_cleared() {
    let town = aged(&[(100, 90), (200, 80), (300, 20), (400, 10)]);
    assert_eq!(cleaned(&town, 50.0), [300, 400]);
    let expired = town.expired(&town.row(EXPIRED).expect("a record"));
    let last = Stamp {
        version: Version(200),
        time: -80,
    };
    assert_eq!(expired, Ok(last));
    assert_eq!(town.guarded().len(), 1);
}

#[test]
fn nothing_happens_without_old_ids() {
    let town = aged(&[(100, 40)]);
    assert_eq!(cleaned(&town, 50.0), [100]);
    assert_eq!(town.row(EXPIRED), None);
    assert_eq!(cleaned(&aged(&[]), 50.0), [0; 0]);
}

#[test]
fn a_refused_cleaning_is_reported_and_repeated() {
    let town = aged(&[(100, 90)]);
    town.refuse_commits(1);
    assert_eq!(cleaned(&town, 50.0), [0; 0]);
    let events = town.events();
    let errors = events
        .iter()
        .filter(|kind| *kind == "IdempotencyIdsCleanerError");
    assert_eq!(errors.count(), 1);
}

#[test]
fn the_status_names_the_oldest_id() {
    let town = aged(&[(100, 90), (200, 80)]);
    let found = block_on(status(&town, &town.begin(Dialect::ReadsItsWrites)));
    let oldest = Stamp {
        version: Version(100),
        time: -90,
    };
    let bytes = 2 * (key(1).len() as i64 + 16);
    let wanted = Status {
        bytes,
        expired: Stamp::default(),
        oldest,
    };
    assert_eq!(found, Ok(wanted));
}
