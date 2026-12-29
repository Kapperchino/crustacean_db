use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    eventual::{Eventual, Settler},
    fault::Fault,
    tasks::TaskId,
};

type Journal = Rc<RefCell<Vec<u32>>>;

struct Farewell {
    journal: Journal,
    entry: u32,
}

impl Drop for Farewell {
    fn drop(&mut self) {
        self.journal.borrow_mut().push(self.entry);
    }
}

fn follow(eventual: Eventual<u32>, journal: &Journal, entry: u32) -> Eventual<()> {
    let journal = journal.clone();
    Eventual::launch(async move {
        let outcome = eventual.await;
        journal.borrow_mut().push(entry);
        outcome.map(|_| ())
    })
}

#[test]
fn listeners_wake_latest_first() {
    let journal = Journal::default();
    let settler = Settler::default();
    let followers: Vec<_> = (0..4)
        .map(|entry| follow(settler.eventual(), &journal, entry))
        .collect();
    settler.settle(Ok(7));
    assert_eq!(*journal.borrow(), [3, 2, 1, 0]);
    assert!(followers.iter().all(Eventual::is_settled));
}

#[test]
fn a_listener_dropped_while_others_wake_is_not_heard() {
    let journal = Journal::default();
    let settler = Settler::default();
    let first = Rc::new(RefCell::new(Some(follow(settler.eventual(), &journal, 0))));
    let victim = first.clone();
    let signal = settler.eventual();
    TaskId::detach(Box::pin(async move {
        signal.await.expect("the value arrives");
        victim.take();
    }));
    settler.settle(Ok(1));
    assert!(journal.borrow().is_empty());
    assert!(first.borrow().is_none());
}

#[test]
fn dropping_the_last_handle_cancels_the_work() {
    let journal = Journal::default();
    let farewell = Farewell {
        journal: journal.clone(),
        entry: 9,
    };
    let endless = Settler::<()>::default();
    let signal = endless.eventual();
    let work = Eventual::launch(async move {
        let _farewell = farewell;
        signal.await
    });
    let copy = work.clone();
    drop(work);
    assert!(journal.borrow().is_empty());
    drop(copy);
    assert_eq!(*journal.borrow(), [9]);
}

#[test]
fn cancelling_drops_the_state_before_telling_the_listeners() {
    let journal = Journal::default();
    let farewell = Farewell {
        journal: journal.clone(),
        entry: 1,
    };
    let endless = Settler::<u32>::default();
    let signal = endless.eventual();
    let work = Eventual::launch(async move {
        let _farewell = farewell;
        signal.await
    });
    let listener = follow(work.clone(), &journal, 2);
    work.cancel();
    assert_eq!(*journal.borrow(), [1, 2]);
    assert_eq!(listener.outcome(), Some(&Err(Fault::CANCELLED)));
}

#[test]
fn regardless_work_outlives_its_handles() {
    let finished = Rc::new(Cell::new(0));
    let gate = Settler::<()>::default();
    let signal = gate.eventual();
    let count = finished.clone();
    let work = Eventual::launch_regardless(async move {
        signal.await?;
        count.set(count.get() + 1);
        Ok(())
    });
    work.cancel();
    assert!(!work.is_settled());
    drop(work);
    gate.settle(Ok(()));
    assert_eq!(finished.get(), 1);
}

#[test]
fn all_finishes_with_the_last_part_or_the_first_fault() {
    let gates: Vec<Settler<u32>> = (0..3).map(|_| Settler::default()).collect();
    let parts = || gates.iter().map(Settler::eventual).collect();
    let whole = Eventual::all(parts());
    gates[1].settle(Ok(1));
    gates[0].settle(Ok(0));
    assert!(!whole.is_settled());
    let late = Eventual::all(parts());
    let fault = Fault::genuine(ErrorCode::IO_ERROR);
    gates[2].settle(Err(fault));
    assert_eq!(whole.outcome(), Some(&Err(fault)));
    assert_eq!(late.outcome(), Some(&Err(fault)));
    assert_eq!(Eventual::<u32>::all(vec![]).outcome(), Some(&Ok(())));
}

#[test]
fn a_dropped_whole_releases_its_parts() {
    let journal = Journal::default();
    let endless = Settler::<u32>::default();
    let farewell = Farewell {
        journal: journal.clone(),
        entry: 5,
    };
    let signal = endless.eventual();
    let part = Eventual::launch(async move {
        let _farewell = farewell;
        signal.await
    });
    let whole = Eventual::all(vec![part]);
    assert!(journal.borrow().is_empty());
    drop(whole);
    assert_eq!(*journal.borrow(), [5]);
}

#[test]
fn a_failure_is_reported_before_it_reaches_a_listener() {
    let journal = Journal::default();
    let gate = Settler::<u32>::default();
    let (signal, reported) = (gate.eventual(), journal.clone());
    let work = Eventual::launch_reported(async move { signal.await }, move |outcome| {
        assert!(outcome.is_err());
        reported.borrow_mut().push(1);
    });
    let (listened, heard) = (work.clone(), journal.clone());
    let listener = Eventual::launch(async move {
        listened.await.ok();
        heard.borrow_mut().push(2);
        Ok(())
    });
    gate.settle(Err(Fault::genuine(ErrorCode::IO_ERROR)));
    assert!(listener.is_settled());
    assert_eq!(*journal.borrow(), [1, 2]);
}

#[test]
fn work_that_panics_reports_and_settles_as_failed() {
    let reported = Rc::new(Cell::new(None));
    let slot = reported.clone();
    let gate = Settler::<()>::default();
    let signal = gate.eventual();
    let work = Eventual::<u32>::launch_reported(
        async move {
            signal.await?;
            panic!("the work is broken")
        },
        move |outcome| slot.set(outcome.err()),
    );
    let whole = Eventual::all(vec![work]);
    gate.settle(Ok(()));
    assert_eq!(whole.outcome(), Some(&Err(Fault::INTERNAL)));
    assert_eq!(reported.get(), Some(Fault::INTERNAL));
}

#[test]
fn a_long_chain_of_finished_work_is_dropped_without_deep_recursion() {
    let gates: Vec<Settler<()>> = (0..200_000).map(|_| Settler::default()).collect();
    let chain = gates.iter().fold(Eventual::ready(()), |chain, gate| {
        chain.and(gate.eventual())
    });
    gates.iter().for_each(|gate| gate.settle(Ok(())));
    assert!(chain.is_settled());
    drop(chain);
}

#[test]
fn a_finished_whole_releases_its_parts() {
    let gate = Settler::<Rc<()>>::default();
    let value = Rc::new(());
    let whole = Eventual::all(vec![gate.eventual()]);
    gate.settle(Ok(value.clone()));
    drop(gate);
    assert!(whole.is_settled());
    assert_eq!(Rc::strong_count(&value), 1);
}

fn counted(settlers: &[Settler<()>], needed: usize) -> Eventual<()> {
    Eventual::quorum(settlers.iter().map(Settler::eventual).collect(), needed)
}

#[test]
fn a_quorum_settles_with_the_needed_successes_and_lets_the_rest_run() {
    let settlers: Vec<Settler<()>> = (0..3).map(|_| Settler::default()).collect();
    let quorum = counted(&settlers, 2);
    settlers[2].settle(Ok(()));
    assert!(!quorum.is_settled());
    settlers[0].settle(Ok(()));
    assert_eq!(quorum.outcome(), Some(&Ok(())));
    settlers[1].settle(Err(Fault::ABANDONED));
    assert_eq!(quorum.outcome(), Some(&Ok(())));
}

#[test]
fn the_first_failure_ends_a_quorum_that_needs_only_one() {
    let settlers: Vec<Settler<()>> = (0..3).map(|_| Settler::default()).collect();
    let quorum = counted(&settlers, 1);
    settlers[1].settle(Err(Fault::ABANDONED));
    assert_eq!(quorum.outcome(), Some(&Err(Fault::ABANDONED)));
}

#[test]
fn an_empty_need_is_met_at_once() {
    assert_eq!(counted(&[], 0).outcome(), Some(&Ok(())));
    assert_eq!(counted(&[Settler::default()], 0).outcome(), Some(&Ok(())));
}

#[test]
fn a_settled_quorum_keeps_its_work_until_it_is_dropped() {
    let journal = Journal::default();
    let endless = |entry| {
        let farewell = Farewell {
            journal: journal.clone(),
            entry,
        };
        Eventual::launch(async move {
            let _farewell = farewell;
            Settler::<()>::default().eventual().await
        })
    };
    let quorum = Eventual::quorum(vec![endless(1), Eventual::ready(()), endless(3)], 1);
    assert!(quorum.is_settled());
    assert!(journal.borrow().is_empty());
    drop(quorum);
    assert_eq!(*journal.borrow(), [1, 3]);
}

#[test]
fn either_side_settles_a_choice_like_upstream() {
    let failed = || Eventual::settled(Err(Fault::ABANDONED));
    let open = || Settler::default().eventual();
    let outcome = |choice: Eventual<()>| choice.outcome().copied();
    assert_eq!(
        outcome(Eventual::ready(()).or(failed())),
        Some(Err(Fault::ABANDONED))
    );
    assert_eq!(
        outcome(failed().or(Eventual::ready(()))),
        Some(Err(Fault::ABANDONED))
    );
    assert_eq!(outcome(Eventual::ready(()).or(open())), Some(Ok(())));
    assert_eq!(outcome(open().or(Eventual::ready(()))), Some(Ok(())));
    assert_eq!(outcome(open().or(open())), None);
}

#[test]
fn a_conclusion_does_not_tell_success_from_failure() {
    let settler = Settler::<u32>::default();
    let concluded = settler.eventual().concluded();
    assert!(!concluded.is_settled());
    settler.settle(Err(Fault::ABANDONED));
    assert_eq!(concluded.outcome(), Some(&Ok(())));
}

#[test]
fn work_left_over_by_a_quorum_ends_before_whoever_waited_goes_on() {
    let journal = Journal::default();
    let settler = Settler::default();
    let farewell = Farewell {
        journal: journal.clone(),
        entry: 1,
    };
    let left_over = Eventual::launch(async move {
        let _farewell = farewell;
        Settler::<()>::default().eventual().await
    });
    let parts = vec![settler.eventual(), left_over];
    let waiting = async move { Eventual::quorum(parts, 1).await };
    let waited = Eventual::launch(waiting);
    let next = {
        let journal = journal.clone();
        Eventual::launch(async move {
            waited.await?;
            journal.borrow_mut().push(2);
            Ok(())
        })
    };
    settler.settle(Ok(()));
    assert_eq!(next.outcome(), Some(&Ok(())));
    assert_eq!(*journal.borrow(), [1, 2]);
}
