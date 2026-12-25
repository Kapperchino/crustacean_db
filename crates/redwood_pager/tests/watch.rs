use crustacean_redwood_pager::watch::{sound, unless_failed};
use crustacean_runtime::{
    eventual::{Eventual, Settler},
    fault::Fault,
};

#[test]
fn background_work_that_panics_fails_the_pager() {
    let failure = Settler::<()>::default();
    let gate = Settler::<()>::default();
    let signal = gate.eventual();
    let endless = Settler::<()>::default();
    let background = sound::<()>(
        async move {
            signal.await?;
            panic!("the background work is broken")
        },
        &failure,
    );
    let caller = Eventual::launch(unless_failed(endless.eventual(), failure.eventual()));
    gate.settle(Ok(()));
    assert_eq!(background.outcome(), Some(&Err(Fault::INTERNAL)));
    assert_eq!(caller.outcome(), Some(&Err(Fault::INTERNAL)));
}
