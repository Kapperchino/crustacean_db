use crustacean_runtime::{
    fault::Fault,
    promise::{Promise, Promised},
};
use crustacean_shard_movement::{jobs::Job, scrub::workforce::Workforce};

async fn failing_after(signal: Promised<()>) -> Result<(), Fault> {
    signal.await?;
    panic!("broken")
}

#[test]
fn a_failed_check_in_a_job_reaches_whoever_waits() {
    let signal = Promise::default();
    let job = Job::start(failing_after(signal.promised()));
    assert!(job.is_running());
    signal.settle(Ok(()));
    assert_eq!(job.outcome().outcome(), Some(Err(Fault::INTERNAL)));
}

#[test]
fn a_failed_check_of_a_member_ends_the_workforce() {
    let workforce = Workforce::default();
    let signal = Promise::default();
    workforce.add(failing_after(signal.promised()));
    workforce.add(async { Promised::never().await });
    let finished = workforce.finished();
    assert_eq!(finished.outcome(), None);
    signal.settle(Ok(()));
    assert_eq!(finished.outcome(), Some(Err(Fault::INTERNAL)));
}
