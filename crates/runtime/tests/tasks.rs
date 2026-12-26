use std::{cell::Cell, future::Future, rc::Rc};

use crustacean_runtime::{
    eventual::Eventual,
    promise::Promise,
    tasks::{TaskId, checkpoint},
};

fn progress_after(interruption: fn(TaskId)) -> u32 {
    progress_through(interruption, checkpoint())
}

fn progress_through<T: 'static>(
    interruption: fn(TaskId),
    wait: impl Future<Output = T> + 'static,
) -> u32 {
    let steps = Rc::new(Cell::new(0));
    let start = Promise::default();
    let (started, progress) = (start.promised(), steps.clone());
    let own = Rc::new(Cell::new(None));
    let known = own.clone();
    let task = TaskId::detach(Box::pin(async move {
        started.await.expect("the start is given");
        progress.set(1);
        interruption(known.get().expect("the task knows itself"));
        wait.await;
        progress.set(2);
    }));
    own.set(Some(task));
    start.settle(Ok(()));
    steps.get()
}

#[test]
fn a_task_cancelled_while_it_runs_stops_at_its_next_checkpoint() {
    assert_eq!(progress_after(TaskId::cancel), 1);
}

#[test]
fn a_checkpoint_does_not_hold_up_a_wanted_task() {
    assert_eq!(progress_after(|_| {}), 2);
}

#[test]
fn a_checkpoint_concerns_only_the_innermost_running_task() {
    let steps = Rc::new(Cell::new(0));
    let progress = steps.clone();
    TaskId::detach(Box::pin(async move {
        assert_eq!(progress_after(TaskId::cancel), 1);
        checkpoint().await;
        progress.set(1);
    }));
    assert_eq!(steps.get(), 1);
}

#[test]
fn a_cancelled_task_goes_no_further_even_if_its_wait_is_over() {
    let settled = || {
        let promise = Promise::default();
        promise.settle(Ok(()));
        promise.promised()
    };
    assert_eq!(progress_through(TaskId::cancel, settled()), 1);
    assert_eq!(progress_through(|_| {}, settled()), 2);
    let ready = || Eventual::settled(Ok(())).into_future();
    assert_eq!(progress_through(TaskId::cancel, ready()), 1);
    assert_eq!(progress_through(|_| {}, ready()), 2);
}
