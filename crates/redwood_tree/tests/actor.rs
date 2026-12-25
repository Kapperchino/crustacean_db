use std::{cell::Cell, rc::Rc};

use crustacean_redwood_tree::actor::Actor;
use crustacean_runtime::{fault::Fault, promise::Promise};

#[test]
fn an_actor_that_panics_reports_and_settles_as_failed() {
    let reported = Rc::new(Cell::new(None));
    let slot = reported.clone();
    let gate = Promise::<()>::default();
    let signal = gate.promised();
    let actor = Actor::<u32>::start_reported(
        async move {
            signal.await?;
            panic!("the actor is broken")
        },
        move |outcome| slot.set(outcome.as_ref().err().copied()),
    );
    gate.settle(Ok(()));
    assert_eq!(actor.outcome(), Some(Err(Fault::INTERNAL)));
    assert_eq!(reported.get(), Some(Fault::INTERNAL));
}
