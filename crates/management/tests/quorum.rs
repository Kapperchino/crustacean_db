mod town;

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect};
use crustacean_core::{address::Address, error::ErrorCode, system::COORDINATORS};
use crustacean_management::quorum::{
    Choice, Outcome, Recognition, Reform, change, choose, reinstate,
};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, executor::block_on, future::ready};
use town::{Draft, Town, Union, address};

fn town(workers: &[(u8, u8)]) -> Town {
    let town = Town::with(&[
        (b"\xff/conf/storage_replicas", b"3"),
        (b"\xff/conf/log_replicas", b"2"),
        (COORDINATORS, b"db@\x01\x0b\x15"),
    ]);
    workers.iter().for_each(|(last, kind)| {
        town.put(&[b"\xff/worker/", &[*last][..]].concat(), &[*last, *kind])
    });
    town
}

fn places(lasts: &[u32]) -> Vec<Address> {
    lasts.iter().map(|last| address(*last, 4500)).collect()
}

fn choice(town: &Town, desired: Option<usize>, current: &[u32]) -> Choice {
    let connection = Union {
        name: b"db"[..].into(),
        places: places(current),
    };
    let transaction = town.begin(Dialect::Native);
    let current = places(current);
    let chosen = choose(town, &transaction, desired, &current, &connection);
    block_on(chosen).unwrap()
}

#[test]
fn coordinators_that_serve_well_are_kept() {
    let town = town(&[(1, 1), (11, 1), (21, 1)]);
    town.recognize(Recognition::Known);
    assert_eq!(choice(&town, None, &[1, 11, 21]), Choice::Kept);
    assert_eq!(
        choice(&town, None, &[1, 11]),
        Choice::Chosen(places(&[1, 11, 21]))
    );
    town.recognize(Recognition::Unknown);
    assert_eq!(
        choice(&town, None, &[1, 11, 21]),
        Choice::Chosen(places(&[1, 11, 21]))
    );
}

#[test]
fn coordinators_are_spread_and_coordinator_processes_come_first() {
    let town = town(&[(1, 1), (2, 1), (11, 1), (12, 13), (21, 1), (32, 13)]);
    assert_eq!(
        choice(&town, Some(3), &[]),
        Choice::Chosen(places(&[32, 12, 2]))
    );
    town.mistrust(12);
    town.put(b"\xff/conf/excluded/1.2.3.32", b"");
    assert_eq!(
        choice(&town, Some(3), &[]),
        Choice::Chosen(places(&[11, 2, 21]))
    );
}

#[test]
fn too_few_zones_yield_an_odd_number_or_none() {
    let town = town(&[(1, 1), (2, 1), (11, 1)]);
    assert_eq!(choice(&town, Some(5), &[1]), Choice::Chosen(places(&[1])));
    assert_eq!(choice(&town, Some(5), &[1, 2, 11]), Choice::TooFew);
}

#[derive(Clone)]
struct Wish {
    name: &'static [u8],
    choices: Choice,
}

impl Reform<Town> for Wish {
    fn name(&self) -> Bytes {
        self.name.into()
    }
    fn desired(
        &self,
        _transaction: &Draft,
        _current: &[Address],
        _connection: &Union,
    ) -> Operation<Choice> {
        ready(Ok(self.choices.clone())).boxed_local()
    }
}

fn changed(town: &Town, name: &'static [u8], choices: Choice) -> Result<Outcome, Fault> {
    let wish = Wish { name, choices };
    block_on(change(town.clone(), town.clone(), wish))
}

#[test]
fn a_change_of_coordinators_ends_as_upstream_ends_it() {
    let town = town(&[]);
    town.recognize(Recognition::Known);
    let same = Choice::Chosen(places(&[21, 1, 11]));
    assert_eq!(changed(&town, b"", same), Ok(Outcome::SameAddresses));
    assert_eq!(
        changed(&town, b"", Choice::Kept),
        Ok(Outcome::SameAddresses)
    );
    let none = Choice::Chosen(Vec::new());
    assert_eq!(changed(&town, b"", none), Ok(Outcome::InvalidAddresses));
    assert_eq!(
        changed(&town, b"", Choice::TooFew),
        Ok(Outcome::NotEnoughMachines)
    );
    assert_eq!(town.pauses(), 1);
    town.refuse_commits(1);
    let moved = changed(&town, b"", Choice::Chosen(places(&[5])));
    assert_eq!(moved, Err(Fault::genuine(ErrorCode::INTERNAL_ERROR)));
    assert_eq!(town.row(COORDINATORS).unwrap(), b"db@\x05"[..]);
    assert_eq!(
        town.events(),
        [
            "AttemptingQuorumChange",
            "RetryQuorumChange",
            "AttemptingQuorumChange",
            "RetryQuorumChange",
        ]
    );
    town.put(COORDINATORS, b"other@\x01");
    let pauses = town.pauses();
    assert_eq!(changed(&town, b"", Choice::Kept), Ok(Outcome::BadState));
    assert_eq!(town.pauses(), pauses + 3);
}

#[test]
fn a_proposal_is_written_or_found_in_place() {
    let town = town(&[]);
    town.recognize(Recognition::Known);
    town.put(b"\xff/previousCoordinators", b"");
    let propose = |text: &[u8], name: &'static [u8]| {
        let transaction = town.begin(Dialect::Native);
        let proposed = Union::parse(text);
        block_on(async {
            let proposed = reinstate(&town, &town, &transaction, proposed, name.into()).await;
            crustacean_backup::database::Transaction::commit(&transaction).await?;
            proposed
        })
        .unwrap()
        .1
    };
    assert_eq!(
        propose(b"db@\x15\x01\x0b", b""),
        Some(Outcome::SameAddresses)
    );
    assert_eq!(town.row(b"\xff/previousCoordinators"), None);
    assert_eq!(propose(b"db@\x07\x08\x05", b"new"), None);
    assert_eq!(town.row(COORDINATORS).unwrap(), b"new@\x05\x07\x08"[..]);
    town.put(COORDINATORS, b"db@\x01");
    town.mistrust(5);
    assert_eq!(propose(b"db@\x05", b""), Some(Outcome::Unreachable));
}
