use crustacean_backup::task_bucket::task::Task;
use crustacean_core::version::Version;
use crustacean_native_backup::{
    settings::{Space, Tuning},
    task::NativeTask,
};
use crustacean_reactor::{
    journal::Silence,
    reactor::{Pace, Reactor},
};
use futures::FutureExt;

fn blank() -> NativeTask<Reactor> {
    NativeTask::blank(Reactor::new(Pace::default(), Silence).expect("a reactor"))
}

#[test]
fn a_task_keeps_its_parameters_in_order() {
    let task = blank();
    task.set(b"type", b"range");
    task.set(b"done", b"block");
    task.set(b"type", b"log");
    assert_eq!(task.find(b"begin"), None);
    assert!(task.demand(b"begin").is_empty());
    let parameters = task.parameters();
    let parameters: Vec<_> = parameters
        .iter()
        .map(|row| (&*row.key, &*row.value))
        .collect();
    let expected: [(&[u8], &[u8]); 3] = [(b"begin", b""), (b"done", b"block"), (b"type", b"log")];
    assert_eq!(parameters, expected);
    task.claim(&"key".into(), Version(7));
    task.postpone(Version(9));
    assert_eq!((&*task.key(), task.deadline()), (&b"key"[..], Version(9)));
}

#[test]
fn a_task_is_extended_by_one_at_a_time() {
    let reactor = Reactor::new(Pace::default(), Silence).expect("a reactor");
    let task = NativeTask::blank(reactor.clone());
    let work = async move {
        let held = task.hold().await?;
        let mut second = task.clone().hold();
        let waits = (&mut second).now_or_never().is_none();
        drop(held);
        second.await.map(|_| waits)
    };
    assert_eq!(reactor.block_on(work).expect("a running reactor"), Ok(true));
}

#[test]
fn tasks_live_where_upstream_keeps_them() {
    let bucket = Space::Files.bucket(&Tuning::default());
    assert_eq!(
        &**bucket.space.key(),
        b"\xff\x02/backup-agent/\x01tasks\x00"
    );
    let milestones = Space::Files.milestones();
    let futures = b"\xff\x02/backup-agent/\x01futures\x00";
    assert_eq!(&**milestones.space.key(), futures);
}
