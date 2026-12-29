use std::{
    any::Any,
    cell::{Cell, RefCell},
    collections::HashMap,
    hash::{BuildHasherDefault, Hasher},
    ptr,
    task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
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
struct Scatter(u64);

const SPREAD: u64 = 0x9E37_79B9_7F4A_7C15;

impl Hasher for Scatter {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        bytes
            .iter()
            .for_each(|byte| self.write_u64(u64::from(*byte)));
    }

    fn write_u64(&mut self, number: u64) {
        self.0 = (self.0 ^ number).wrapping_mul(SPREAD);
    }
}

#[derive(Default)]
struct Tasks {
    started: u64,
    phases: HashMap<TaskId, Phase, BuildHasherDefault<Scatter>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Doom {
    Spared,
    Sealed,
}

thread_local! {
    static TASKS: &'static RefCell<Tasks> = Box::leak(Box::default());
    static CURRENT: Cell<Option<TaskId>> = const { Cell::new(None) };
    static DOOM: Cell<Doom> = const { Cell::new(Doom::Spared) };
    static SEALED: Cell<u64> = const { Cell::new(0) };
    static REMAINS: Cell<Vec<Box<dyn Any>>> = const { Cell::new(Vec::new()) };
}

pub fn outlast(remains: impl Any) {
    let mut kept = REMAINS.take();
    kept.push(Box::new(remains));
    REMAINS.set(kept);
}

pub fn is_doomed() -> bool {
    DOOM.get() == Doom::Sealed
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

static ALARM: RawWakerVTable = RawWakerVTable::new(
    |id| RawWaker::new(id, &ALARM),
    |id| TaskId::of_alarm(id).wake(),
    |id| TaskId::of_alarm(id).wake(),
    |_| {},
);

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
            waker: id.waker(),
        });
        id
    }

    pub fn is_unfinished(self) -> bool {
        TASKS.with(|tasks| tasks.borrow().phases.contains_key(&self))
    }

    pub fn cancel(self) {
        let job = self.interrupt(Phase::Cancelled);
        match job {
            Some(_) => self.forget(),
            None => self.seal(),
        }
        drop(job);
    }

    fn of_alarm(id: *const ()) -> Self {
        Self(id.addr() as u64)
    }

    fn waker(self) -> Waker {
        let id = ptr::without_provenance(self.0 as usize);
        unsafe { Waker::from_raw(RawWaker::new(id, &ALARM)) }
    }

    fn seal(self) {
        SEALED.set(SEALED.get() + 1);
        if CURRENT.get() == Some(self) && self.is_cancelled() {
            DOOM.set(Doom::Sealed);
        }
    }

    fn doom_after(self, sealed: u64, earlier: Doom) -> Doom {
        match SEALED.get() != sealed && self.is_cancelled() {
            true => Doom::Sealed,
            false => earlier,
        }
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
        let (doom, sealed) = (DOOM.replace(Doom::Spared), SEALED.get());
        let earlier = REMAINS.take();
        let polled = job.work.as_mut().poll(&mut Context::from_waker(&job.waker));
        CURRENT.set(outer);
        DOOM.set(outer.map_or(Doom::Spared, |outer| outer.doom_after(sealed, doom)));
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
