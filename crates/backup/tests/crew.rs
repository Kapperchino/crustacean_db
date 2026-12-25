use crustacean_backup::crew::Crew;
use crustacean_runtime::{
    fault::Fault,
    promise::{Promise, Promised},
};

async fn failing_after(signal: Promised<()>) -> Result<(), Fault> {
    signal.await?;
    panic!("broken")
}

#[test]
fn a_failed_assertion_of_a_member_fails_the_crew() {
    let crew = Crew::default();
    let signal = Promise::default();
    crew.enlist(failing_after(signal.promised()));
    assert_eq!(crew.failure().outcome(), None);
    signal.settle(Ok(()));
    assert_eq!(crew.failure().outcome(), Some(Err(Fault::INTERNAL)));
}
