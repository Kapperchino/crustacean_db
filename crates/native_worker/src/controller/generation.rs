use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_cluster_controller::{
    generation::{Agreement, Archive, Chronicle, Completion, Sentry, stand_guard},
    log_recovery::Finality,
};
use crustacean_coordination::{
    movable::MovableState,
    state::{Lag, Slowness, StateSettings},
};
use crustacean_runtime::{
    crew::Crew, eventual::Eventual, fault::Fault, host::Operation, promise::Promise,
};
use crustacean_wire::interface::core_state::CoreState;
use futures::FutureExt;

use super::electors::Electors;
use crate::voice::Voice;

const SETTINGS: StateSettings = StateSettings {
    lag: Lag {
        slowness: Slowness::Occasional,
        longest: 1.0,
    },
    conflict_interval: 1.0,
};

type State = Rc<MovableState<Electors>>;

pub struct Ledger {
    voice: Voice,
    electors: Electors,
    crew: Rc<Crew>,
    state: RefCell<State>,
    raw: RefCell<Bytes>,
    pub former: RefCell<CoreState>,
    pub current: RefCell<CoreState>,
    finality: Cell<Finality>,
    switched: RefCell<Promise<()>>,
    writing: RefCell<Eventual<()>>,
    pub complete: Promise<()>,
}

struct Watchman {
    ledger: Rc<Ledger>,
    state: State,
    switched: Promise<()>,
}

impl Sentry for Watchman {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.ledger.voice
    }

    fn conflict(&self) -> Operation<()> {
        self.state.state().clone().conflict().boxed_local()
    }

    fn switched(&self) -> Operation<()> {
        self.switched.promised().boxed_local()
    }

    fn completion(&self) -> Completion {
        match self.ledger.complete.is_settled() {
            true => Completion::Reached,
            false => Completion::Pending,
        }
    }
}

struct Volume {
    ledger: Rc<Ledger>,
    next: CoreState,
}

fn unreadable(error: anyhow::Error) -> Fault {
    Fault::violated(&format!("the coordinated state is readable: {error:#}"))
}

impl Ledger {
    pub fn new(voice: Voice, electors: Electors, crew: Rc<Crew>) -> Rc<Self> {
        Rc::new(Self {
            voice,
            state: RefCell::new(MovableState::new(electors.clone(), SETTINGS)),
            electors,
            crew,
            raw: RefCell::default(),
            former: RefCell::new(CoreState::unwritten()),
            current: RefCell::new(CoreState::unwritten()),
            finality: Cell::new(Finality::Interim),
            switched: RefCell::default(),
            writing: RefCell::new(Eventual::ready(())),
            complete: Promise::default(),
        })
    }

    fn state(&self) -> State {
        self.state.borrow().clone()
    }

    fn guard(self: &Rc<Self>) -> Eventual<()> {
        Eventual::launch(stand_guard(Watchman {
            ledger: self.clone(),
            state: self.state(),
            switched: self.switched.borrow().clone(),
        }))
    }

    fn watch(self: &Rc<Self>, guard: Eventual<()>) {
        self.crew.add(async move { guard.await });
    }

    fn volume(self: &Rc<Self>, next: CoreState) -> Chronicle<Volume> {
        Chronicle {
            archive: Volume {
                ledger: self.clone(),
                next,
            },
        }
    }

    pub async fn read(self: Rc<Self>) -> Result<(), Fault> {
        self.volume(CoreState::unwritten()).read().await
    }

    pub async fn write(self: Rc<Self>, next: CoreState, finality: Finality) -> Result<(), Fault> {
        let writing = Eventual::launch(self.volume(next).write(finality));
        self.writing.replace(writing.clone());
        writing.await
    }

    pub fn unfinished_write(&self) -> Option<Eventual<()>> {
        let writing = self.writing.borrow().clone();
        (!writing.is_settled()).then_some(writing)
    }

    pub fn relocate(&self, destination: Bytes) -> Operation<()> {
        self.state().relocate(destination).boxed_local()
    }
}

impl Archive for Volume {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.ledger.voice
    }

    fn load(&self) -> Operation<()> {
        let ledger = self.ledger.clone();
        async move {
            let raw = ledger.state().read().await?;
            ledger.raw.replace(raw);
            Ok(())
        }
        .boxed_local()
    }

    fn enlist(&self) -> Result<(), Fault> {
        let guard = self.ledger.guard();
        guard.outcome().cloned().unwrap_or(Ok(()))?;
        self.ledger.watch(guard);
        Ok(())
    }

    fn restore(&self) -> Result<(), Fault> {
        let stored = CoreState::stored(&self.ledger.raw.borrow()).map_err(unreadable)?;
        self.ledger.former.replace(stored.clone());
        self.ledger.current.replace(stored);
        Ok(())
    }

    fn latest(&self) -> Finality {
        self.ledger.finality.get()
    }

    fn close(&self) {
        self.ledger.finality.set(Finality::Final);
    }

    fn store(&self) -> Operation<()> {
        self.ledger
            .state()
            .replace(self.next.document())
            .boxed_local()
    }

    fn adopt(&self) {
        self.ledger.current.replace(self.next.clone());
    }

    fn reopen(&self) {
        self.ledger.switched.borrow().settle(Ok(()));
        let state = MovableState::new(self.ledger.electors.clone(), SETTINGS);
        self.ledger.state.replace(state);
    }

    fn reread(&self) -> Operation<Agreement> {
        let (state, next) = (self.ledger.state(), self.next.clone());
        async move {
            let raw = state.read().await?;
            let found = CoreState::stored(&raw).map_err(unreadable)?;
            Ok(match found.is_equivalent(&next) {
                true => Agreement::Unchanged,
                false => Agreement::Changed,
            })
        }
        .boxed_local()
    }

    fn reenlist(&self) {
        self.ledger.switched.replace(Promise::default());
        self.ledger.watch(self.ledger.guard());
    }

    fn complete(&self) {
        self.ledger.complete.settle(Ok(()));
    }
}
