use std::{
    any::Any,
    cell::{Cell, RefCell},
    collections::HashMap,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
};

use futures::{
    FutureExt,
    future::{LocalBoxFuture, pending},
};

use crate::{assertion::asserting, fault::Fault};

type Work = LocalBoxFuture<'static, ()>;

struct Job {
    work: Work,
    waker: Waker,
}

enum Phase {
    Idle(Job),
    Running,
    Woken,
    Cancelled,
}

enum Verdict {
    Repeat,
    Suspend,
    Finish,
}

#[derive(Default)]
struct Tasks {
    started: u64,
    phases: HashMap<TaskId, Phase>,
}

thread_local! {
    static TASKS: &'static RefCell<Tasks> = Box::leak(Box::default());
    static CURRENT: Cell<Option<TaskId>> = const { Cell::new(None) };
    static REMAINS: Cell<Vec<Box<dyn Any>>> = const { Cell::new(Vec::new()) };
}

pub fn outlast(remains: impl Any) {
    let mut kept = REMAINS.take();
    kept.push(Box::new(remains));
    REMAINS.set(kept);
}

pub fn is_doomed() -> bool {
    CURRENT.get().is_some_and(TaskId::is_cancelled)
}

pub fn unless_doomed<T>(poll: impl FnOnce() -> Poll<T>) -> Poll<T> {
    match is_doomed() {
        true => Poll::Pending,
        false => poll(),
    }
}

pub async fn checkpoint() {
    if is_doomed() {
        pending().await
    }
}

pub async fn awaited<T>(work: impl Future<Output = T>) -> T {
    let outcome = work.await;
    checkpoint().await;
    outcome
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TaskId(pub u64);

struct Alarm(TaskId);

impl Wake for Alarm {
    fn wake(self: Arc<Self>) {
        self.0.wake();
    }
}

impl TaskId {
    pub fn spawn<T: 'static>(
        work: impl Future<Output = Result<T, Fault>> + 'static,
        conclude: impl FnOnce(Result<T, Fault>) + 'static,
    ) -> Self {
        Self::detach(
            async move {
                let outcome = asserting(work).await;
                conclude(outcome);
            }
            .boxed_local(),
        )
    }

    pub fn detach(work: Work) -> Self {
        let id = TASKS.with(|tasks| {
            let mut tasks = tasks.borrow_mut();
            tasks.started += 1;
            Self(tasks.started)
        });
        id.drive(Job {
            work,
            waker: Waker::from(Arc::new(Alarm(id))),
        });
        id
    }

    pub fn is_unfinished(self) -> bool {
        TASKS.with(|tasks| tasks.borrow().phases.contains_key(&self))
    }

    pub fn cancel(self) {
        let job = self.interrupt(Phase::Cancelled);
        if job.is_some() {
            self.forget();
        }
        drop(job);
    }

    fn is_cancelled(self) -> bool {
        TASKS.with(|tasks| {
            let tasks = tasks.borrow();
            matches!(tasks.phases.get(&self), Some(Phase::Cancelled))
        })
    }

    fn wake(self) {
        if let Some(job) = self.interrupt(Phase::Woken) {
            self.drive(job);
        }
    }

    fn interrupt(self, interruption: Phase) -> Option<Job> {
        TASKS.with(|tasks| {
            let mut tasks = tasks.borrow_mut();
            let phase = tasks.phases.get_mut(&self)?;
            match std::mem::replace(phase, interruption) {
                Phase::Idle(job) => Some(job),
                Phase::Cancelled => {
                    *phase = Phase::Cancelled;
                    None
                }
                Phase::Running | Phase::Woken => None,
            }
        })
    }

    fn drive(self, mut job: Job) {
        self.enter(Phase::Running);
        let mut verdict = self.poll(&mut job);
        while let Verdict::Repeat = verdict {
            verdict = self.poll(&mut job);
        }
        match verdict {
            Verdict::Suspend => self.enter(Phase::Idle(job)),
            Verdict::Finish | Verdict::Repeat => {
                self.forget();
                drop(job);
            }
        }
    }

    fn poll(self, job: &mut Job) -> Verdict {
        let outer = CURRENT.replace(Some(self));
        let earlier = REMAINS.take();
        let polled = job.work.as_mut().poll(&mut Context::from_waker(&job.waker));
        CURRENT.set(outer);
        drop(REMAINS.replace(earlier));
        TASKS.with(|tasks| {
            let mut tasks = tasks.borrow_mut();
            let phase = tasks
                .phases
                .get_mut(&self)
                .expect("a running task is registered");
            match (polled, &phase) {
                (Poll::Ready(()), _) | (Poll::Pending, Phase::Cancelled) => Verdict::Finish,
                (Poll::Pending, Phase::Woken) => {
                    *phase = Phase::Running;
                    Verdict::Repeat
                }
                (Poll::Pending, Phase::Running | Phase::Idle(_)) => Verdict::Suspend,
            }
        })
    }

    fn enter(self, phase: Phase) {
        TASKS.with(|tasks| tasks.borrow_mut().phases.insert(self, phase));
    }

    fn forget(self) {
        TASKS.with(|tasks| tasks.borrow_mut().phases.remove(&self));
    }
}
