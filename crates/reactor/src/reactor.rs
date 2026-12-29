use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    io,
    ops::Range,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{Receiver, Sender, channel},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    promise::Promise,
    tasks::TaskId,
};
use futures::{FutureExt, future::LocalBoxFuture, future::pending};
use mio::{Events, Interest, Poll, Token, Waker, event::Source};

use crate::{
    agenda::{Agenda, Task},
    chance::seed_from_system,
    journal::Journal,
    readiness::Readiness,
};

const BELL: Token = Token(0);
const EVENTS: usize = 1_024;
const FOREVER: f64 = 4e12;
const FLUSHING: f64 = 0.25;
const JITTER: Range<f64> = 0.9..1.1;

pub type Errand = Box<dyn FnOnce() + Send>;

struct Call {
    priority: Priority,
    errand: Errand,
}

struct Sleeper {
    waker: Waker,
    is_asleep: AtomicBool,
}

impl Sleeper {
    fn wake(&self) -> io::Result<()> {
        match self.is_asleep.swap(false, Ordering::SeqCst) {
            true => self.waker.wake(),
            false => Ok(()),
        }
    }
}

#[derive(Clone)]
pub struct Bell {
    calls: Sender<Call>,
    sleeper: Arc<Sleeper>,
}

impl Bell {
    pub fn ring(&self, priority: Priority, errand: Errand) -> io::Result<()> {
        let call = Call { priority, errand };
        match self.calls.send(call) {
            Ok(()) => self.sleeper.wake(),
            Err(_) => Ok(()),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Pace {
    pub slice: Duration,
    pub tasks_per_check: u32,
}

impl Default for Pace {
    fn default() -> Self {
        Self {
            slice: Duration::from_millis(1),
            tasks_per_check: 100,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Running,
    Stopped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Slice {
    Fresh,
    Spent,
}

#[derive(Clone, Copy)]
struct Clock {
    started: Instant,
    since_epoch: Duration,
}

impl Clock {
    fn start() -> Self {
        let since_epoch = SystemTime::now().duration_since(UNIX_EPOCH);
        Self {
            started: Instant::now(),
            since_epoch: since_epoch.unwrap_or_default(),
        }
    }

    fn read(&self) -> f64 {
        (self.since_epoch + self.started.elapsed()).as_secs_f64()
    }
}

struct Core {
    agenda: RefCell<Agenda>,
    calls: Receiver<Call>,
    bell: Bell,
    poll: RefCell<Poll>,
    events: RefCell<Events>,
    sources: RefCell<HashMap<Token, Readiness>>,
    issued: Cell<usize>,
    clock: Clock,
    now: Cell<f64>,
    priority: Cell<Priority>,
    slice_began: Cell<Instant>,
    busy: Cell<Duration>,
    slice: Cell<Slice>,
    stage: Cell<Stage>,
    pace: Pace,
    journal: Box<dyn Journal>,
}

#[derive(Clone)]
pub struct Reactor(Rc<Core>);

impl Reactor {
    pub fn new(pace: Pace, journal: impl Journal + 'static) -> io::Result<Self> {
        seed_from_system()?;
        let poll = Poll::new()?;
        let sleeper = Arc::new(Sleeper {
            waker: Waker::new(poll.registry(), BELL)?,
            is_asleep: AtomicBool::new(false),
        });
        let (sender, calls) = channel();
        let clock = Clock::start();
        Ok(Self(Rc::new(Core {
            agenda: RefCell::default(),
            calls,
            bell: Bell {
                calls: sender,
                sleeper,
            },
            poll: RefCell::new(poll),
            events: RefCell::new(Events::with_capacity(EVENTS)),
            sources: RefCell::default(),
            issued: Cell::new(BELL.0),
            now: Cell::new(clock.read()),
            clock,
            priority: Cell::new(Priority::ZERO),
            slice_began: Cell::new(clock.started),
            busy: Cell::default(),
            slice: Cell::new(Slice::Fresh),
            stage: Cell::new(Stage::Running),
            pace,
            journal: Box::new(journal),
        })))
    }

    pub fn bell(&self) -> Bell {
        self.0.bell.clone()
    }

    pub fn stop(&self) {
        self.0.stage.set(Stage::Stopped);
    }

    pub fn register(&self, source: &mut impl Source) -> io::Result<Registration> {
        let token = Token(self.0.issued.get() + 1);
        self.0.issued.set(token.0);
        let readiness = Readiness::default();
        let interest = Interest::READABLE | Interest::WRITABLE;
        let poll = self.0.poll.borrow();
        poll.registry().register(source, token, interest)?;
        let mut sources = self.0.sources.borrow_mut();
        sources.insert(token, readiness.clone());
        Ok(Registration {
            reactor: self.clone(),
            token,
            readiness,
        })
    }

    fn monotonic(&self) -> f64 {
        self.0.clock.read()
    }

    fn answer_calls(&self) {
        let calls = self.0.calls.try_iter();
        let mut agenda = self.0.agenda.borrow_mut();
        calls.for_each(|Call { priority, errand }| agenda.add(priority, errand));
    }

    fn react(&self, patience: Option<Duration>) -> io::Result<()> {
        let mut events = self.0.events.borrow_mut();
        let polled = self.0.poll.borrow_mut().poll(&mut events, patience);
        polled.or_else(|error| match error.kind() {
            io::ErrorKind::Interrupted => Ok(()),
            _ => Err(error),
        })?;
        let heard: Vec<(Readiness, _)> = {
            let sources = self.0.sources.borrow();
            let known = |event: &mio::event::Event| {
                let readiness = sources.get(&event.token())?;
                Some((readiness.clone(), event.clone()))
            };
            events.iter().filter_map(known).collect()
        };
        drop(events);
        heard
            .iter()
            .for_each(|(readiness, event)| readiness.notice(event));
        Ok(())
    }

    fn patience(&self) -> Option<Duration> {
        let agenda = self.0.agenda.borrow();
        match (agenda.first(), agenda.next_timer()) {
            (Some(_), _) => Some(Duration::ZERO),
            (None, None) => None,
            (None, Some(at)) => {
                let left = (at - self.monotonic()).max(0.0);
                Some(Duration::from_secs_f64(left))
            }
        }
    }

    fn sleep(&self) -> io::Result<()> {
        let is_asleep = &self.0.bell.sleeper.is_asleep;
        is_asleep.store(true, Ordering::SeqCst);
        self.answer_calls();
        let woken = self.react(self.patience());
        is_asleep.store(false, Ordering::SeqCst);
        woken
    }

    pub fn turn(&self) -> io::Result<()> {
        self.answer_calls();
        match self.patience() {
            Some(Duration::ZERO) => self.react(Some(Duration::ZERO)),
            _ => self.sleep(),
        }?;
        self.0.now.set(self.monotonic());
        self.0.agenda.borrow_mut().advance(self.0.now.get());
        self.answer_calls();
        self.0.slice_began.set(Instant::now());
        self.0.slice.set(Slice::Fresh);
        let woken = Instant::now();
        let mut done = 0;
        let mut task = self.next();
        while let Some(Task { priority, work, .. }) = task {
            self.0.priority.set(priority);
            work();
            done += 1;
            if done % self.0.pace.tasks_per_check == 0 {
                self.react(Some(Duration::ZERO))?;
            }
            task = match self.should_yield(Priority::MAX) {
                true => None,
                false => self.next(),
            };
        }
        self.0.busy.set(self.0.busy.get() + woken.elapsed());
        Ok(())
    }

    pub fn busy_seconds(&self) -> f64 {
        self.0.busy.get().as_secs_f64()
    }

    fn next(&self) -> Option<Task> {
        let is_running = self.0.stage.get() == Stage::Running;
        let task = is_running.then(|| self.0.agenda.borrow_mut().next());
        task.flatten()
    }

    async fn flush_regularly(self) -> Result<(), Fault> {
        loop {
            self.pause(FLUSHING, Priority::FLUSH_TRACE).await?;
            self.0.journal.flush(self.now());
        }
    }

    pub fn run(&self) -> io::Result<()> {
        let flushing = TaskId::spawn(self.clone().flush_regularly(), |_| {});
        while self.0.stage.get() == Stage::Running {
            self.turn()?;
        }
        let abandoned = self.0.agenda.borrow_mut().clear();
        drop(abandoned);
        flushing.cancel();
        self.0.journal.flush(self.monotonic());
        Ok(())
    }

    pub fn block_on<T: 'static>(
        &self,
        work: impl Future<Output = Result<T, Fault>> + 'static,
    ) -> io::Result<Result<T, Fault>> {
        let slot = Rc::new(RefCell::new(None));
        let (landing, reactor) = (slot.clone(), self.clone());
        TaskId::spawn(work, move |outcome| {
            landing.replace(Some(outcome));
            reactor.stop();
        });
        self.run()?;
        Ok(slot.take().unwrap_or(Err(Fault::CANCELLED)))
    }

    fn should_yield(&self, priority: Priority) -> bool {
        self.answer_calls();
        let agenda = self.0.agenda.borrow();
        let is_outranked = agenda.first().is_some_and(|task| task.precedes(priority));
        let is_spent = self.0.slice.get() == Slice::Spent
            || self.0.slice_began.get().elapsed() > self.0.pace.slice;
        if is_spent {
            self.0.slice.set(Slice::Spent);
        }
        is_outranked || is_spent
    }

    fn effective(&self, priority: Priority) -> Priority {
        match priority {
            Priority::DEFAULT_YIELD => self.0.priority.get(),
            priority => priority,
        }
    }
}

pub struct Registration {
    reactor: Reactor,
    token: Token,
    pub readiness: Readiness,
}

impl Registration {
    pub fn cancel(&self, source: &mut impl Source) -> io::Result<()> {
        let poll = self.reactor.0.poll.borrow();
        poll.registry().deregister(source)
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut sources = self.reactor.0.sources.borrow_mut();
        sources.remove(&self.token);
    }
}

impl Host for Reactor {
    fn setting(&self) -> Setting {
        Setting::Real
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        TaskId::detach(task);
    }

    fn now(&self) -> f64 {
        self.0.now.get()
    }

    fn timer(&self) -> f64 {
        self.monotonic()
    }

    fn priority(&self) -> Priority {
        self.0.priority.get()
    }

    fn set_priority(&self, priority: Priority) {
        self.0.priority.set(priority);
    }

    fn pause(&self, seconds: f64, priority: Priority) -> Operation<()> {
        let promise = Promise::default();
        let elapsed = promise.promised();
        let work = Box::new(move || promise.settle(Ok(())));
        let mut agenda = self.0.agenda.borrow_mut();
        match seconds {
            FOREVER.. => pending().boxed_local(),
            seconds if seconds > 0.0 => {
                agenda.add_at(self.now() + seconds, priority, work);
                elapsed.boxed_local()
            }
            _ => {
                agenda.add(priority, work);
                elapsed.boxed_local()
            }
        }
    }

    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        let share = JITTER.start + (JITTER.end - JITTER.start) * self.uniform();
        self.pause(seconds * share, priority)
    }

    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
    }

    fn give_way(&self, priority: Priority) -> Option<Operation<()>> {
        let priority = self.effective(priority);
        match self.should_yield(priority) {
            true => Some(self.pause(0.0, priority)),
            false => {
                self.set_priority(priority);
                None
            }
        }
    }

    fn breathe(&self) -> Option<Operation<()>> {
        self.give_way(Priority::DEFAULT_YIELD)
    }

    fn is_pressed(&self, priority: Priority) -> bool {
        self.should_yield(self.effective(priority))
    }

    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        false
    }

    fn uniform(&self) -> f64 {
        fastrand::f64()
    }

    fn between(&self, range: Range<i64>) -> i64 {
        fastrand::i64(range)
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        let width = (range.end - range.start) as f64;
        let skewed = width.powf(self.uniform()).floor() as i64;
        (range.start + skewed).min(range.end - 1)
    }

    fn report(&self, event: Event) {
        self.0.journal.write(self.monotonic(), event);
    }

    fn notices(&self, severity: Severity) -> bool {
        self.0.journal.notices(severity)
    }
}
