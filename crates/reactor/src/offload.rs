use std::{
    any::Any,
    cell::{Cell, RefCell},
    collections::HashMap,
    io,
    sync::{
        Arc, Mutex, PoisonError,
        mpsc::{Receiver, Sender, channel},
    },
    thread,
};

use crustacean_runtime::{
    priority::Priority,
    promise::{Promise, Promised},
};

use crate::reactor::Bell;

type Work = Box<dyn FnOnce() + Send>;
type Luggage = Box<dyn Any + Send>;
type Landing = Box<dyn FnOnce(Luggage)>;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct Ticket(u64);

thread_local! {
    static ISSUED: Cell<u64> = const { Cell::new(0) };
    static LANDINGS: RefCell<HashMap<Ticket, Landing>> = RefCell::default();
}

impl Ticket {
    fn expecting(landing: Landing) -> Self {
        let ticket = Self(ISSUED.replace(ISSUED.get() + 1));
        LANDINGS.with_borrow_mut(|landings| landings.insert(ticket, landing));
        ticket
    }

    fn land(self, luggage: Luggage) {
        let landing = LANDINGS.with_borrow_mut(|landings| landings.remove(&self));
        if let Some(landing) = landing {
            landing(luggage);
        }
    }
}

#[derive(Clone)]
pub struct Offload {
    work: Sender<Work>,
    bell: Bell,
}

fn labour(work: Arc<Mutex<Receiver<Work>>>) {
    let next = || {
        let work = work.lock().unwrap_or_else(PoisonError::into_inner);
        work.recv()
    };
    while let Ok(work) = next() {
        work();
    }
}

impl Offload {
    pub fn with_threads(count: usize, bell: Bell) -> io::Result<Self> {
        let (sender, receiver) = channel();
        let receiver = Arc::new(Mutex::new(receiver));
        (0..count).try_for_each(|number| {
            let receiver = receiver.clone();
            let builder = thread::Builder::new().name(format!("fdb-offload-{number}"));
            builder.spawn(move || labour(receiver)).map(drop)
        })?;
        Ok(Self { work: sender, bell })
    }

    pub fn run<T: Clone + Send + 'static>(
        &self,
        priority: Priority,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Promised<T> {
        let promise = Promise::default();
        let promised = promise.promised();
        let ticket = Ticket::expecting(Box::new(move |luggage| {
            if let Ok(result) = luggage.downcast::<T>() {
                promise.settle(Ok(*result));
            }
        }));
        let bell = self.bell.clone();
        let job = Box::new(move || {
            let result: Luggage = Box::new(work());
            bell.ring(priority, Box::new(move || ticket.land(result)))
                .unwrap_or_default();
        });
        self.work.send(job).unwrap_or_default();
        promised
    }
}
