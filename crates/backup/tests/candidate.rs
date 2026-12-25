mod bench;

use std::{cell::RefCell, collections::BTreeSet, rc::Rc};

use bench::{Bench, Dice, store::Store};
use bytes::Bytes;
use crustacean_backup::{
    actor::Actor,
    restore::candidate::{Candidate, Standing},
    uid::Uid,
    wire::{Reader, Writer},
};
use crustacean_runtime::fault::Fault;
use futures::future::try_join_all;

const TRIGGER: &[u8] = b"\xff\x02/restoreRequestTrigger";
const LEADER: &[u8] = b"\xff\x02/restoreLeader";
const WORKERS: u64 = 6;

fn interface(id: Uid) -> Bytes {
    id.write(Writer::default().u64(0x0FDB_00B0_6301_0000))
        .bytes(b"endpoints")
        .finish()
}

fn worker_of(interface: &Bytes) -> Result<Uid, Fault> {
    let mut reader = Reader::versioned(interface)?;
    Uid::read(&mut reader)
}

fn candidate(bench: &Bench, store: &Store, id: Uid) -> Candidate<Bench, Store> {
    Candidate {
        host: bench.clone(),
        database: store.clone(),
        id,
        interface: interface(id),
        row_limit: 1000,
        explain: |fault| format!("error {}", fault.code.0),
    }
}

#[test]
fn one_leader_learns_of_every_follower() {
    (1..200).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let bench = Bench::new(&dice);
        let store = Store::new(&bench);
        let ids: Vec<Uid> = (0..WORKERS).map(|_| Uid([dice.roll(), 1])).collect();
        let elections = ids.iter().map(|id| {
            let waiting = candidate(&bench, &store, *id);
            let standing = candidate(&bench, &store, *id);
            async move {
                waiting.wait_for_orders().await?;
                standing.stand(0.001, worker_of).await
            }
        });
        let election = Actor::launch(try_join_all(elections.collect::<Vec<_>>()));
        assert!(election.outcome().is_none());
        store.set(TRIGGER, Bytes::from_static(b"1"));
        let standings = bench.finish(&election).expect("everyone votes");
        let (leaders, followers): (Vec<_>, Vec<_>) = ids
            .iter()
            .zip(standings)
            .partition(|(_, standing)| *standing == Standing::Leader);
        assert_eq!(leaders.len(), 1);
        let leader = candidate(&bench, &store, *leaders[0].0);
        let roster = Rc::new(RefCell::new(BTreeSet::new()));
        let enlisted = roster.clone();
        let gathered = Actor::launch(leader.gather(followers.len(), move |interface| {
            enlisted.borrow_mut().insert(worker_of(interface)?);
            Ok(())
        }));
        assert_eq!(bench.finish(&gathered), Ok(()));
        assert_eq!(
            *roster.borrow(),
            followers.iter().map(|(id, _)| **id).collect()
        );
        let retired = Actor::launch(candidate(&bench, &store, *followers[0].0).retire());
        assert_eq!(bench.finish(&retired), Ok(()));
        let left = store.rows().keys().filter(|key| key.len() > 40).count();
        assert!(left < followers.len());
    });
}

#[test]
fn an_unreadable_leader_fails_the_election() {
    let dice = Dice::seeded(1);
    let bench = Bench::new(&dice);
    let store = Store::new(&bench);
    store.set(LEADER, Bytes::from_static(b"damaged"));
    let standing = candidate(&bench, &store, Uid([1, 1])).stand(0.0, worker_of);
    let elected = Actor::launch(standing);
    assert_eq!(bench.finish(&elected), Err(Fault::INTERNAL));
}
