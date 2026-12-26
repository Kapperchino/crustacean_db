use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_coordination::identity::Identity;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::{Event, Reporter},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{
    client::{
        Catalogue, ConfigTransaction,
        draft::Draft,
        nodes::{Dictionary, Node, Setting},
    },
    generation::Generation,
};

const FIRST_PAUSE: f64 = 0.01;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Progress {
    #[default]
    Drafting,
    Committed,
}

fn entity(identity: Identity) -> Reporter {
    Reporter::Entity([identity.first, identity.second])
}

async fn open(
    node: Rc<impl Node>,
    host: impl Host,
    identity: Option<Identity>,
) -> Result<Generation, Fault> {
    if let Some(identity) = identity {
        host.report(Event::info(c"SimpleConfigTransactionGettingReadVersion").by(entity(identity)));
    }
    let generation = node.open().await?;
    if let Some(identity) = identity {
        host.report(
            Event::info(c"SimpleConfigTransactionGotReadVersion")
                .by(entity(identity))
                .detail(c"Version", generation.live.0),
        );
    }
    Ok(generation)
}

pub struct SingleTransaction<D, N> {
    dictionary: D,
    node: Rc<N>,
    generation: RefCell<Option<Eventual<Generation>>>,
    draft: RefCell<Draft>,
    progress: Cell<Progress>,
    retries: Cell<u32>,
    identity: Cell<Option<Identity>>,
}

impl<D: Dictionary, N: Node> SingleTransaction<D, N> {
    pub fn new(dictionary: D, node: N) -> Rc<Self> {
        Rc::new(Self {
            dictionary,
            node: Rc::new(node),
            generation: RefCell::default(),
            draft: RefCell::default(),
            progress: Cell::default(),
            retries: Cell::default(),
            identity: Cell::default(),
        })
    }

    fn note(&self, describe: impl FnOnce(Identity) -> Event) {
        self.identity
            .get()
            .map(describe)
            .into_iter()
            .for_each(|event| self.dictionary.host().report(event));
    }

    fn generation(&self) -> Eventual<Generation> {
        let known = self.generation.borrow().clone();
        known.unwrap_or_else(|| {
            let host = self.dictionary.host().clone();
            let opening = Eventual::launch(open(self.node.clone(), host, self.identity.get()));
            self.generation.replace(Some(opening.clone()));
            opening
        })
    }

    async fn look_up(self: Rc<Self>, name: Bytes) -> Result<Option<Bytes>, Fault> {
        let opening = self.generation();
        let key = self.dictionary.key(&name)?;
        let generation = opening.await?;
        self.note(|identity| {
            Event::info(c"SimpleConfigTransactionGettingValue")
                .by(entity(identity))
                .detail(c"ConfigClass", key.class_label())
                .detail(c"KnobName", &key.knob)
        });
        let found = self.node.value(generation, &key).await?;
        self.note(|identity| {
            let text = found.as_ref().map(|setting| setting.text.clone());
            Event::info(c"SimpleConfigTransactionGotValue")
                .by(entity(identity))
                .detail(c"Value", text.unwrap_or_default())
        });
        Ok(found.map(|Setting { packed, .. }| packed))
    }

    async fn list(self: Rc<Self>, begin: Bytes, end: Bytes) -> Result<Vec<Bytes>, Fault> {
        let catalogue = Catalogue::listed_in(&begin, &end)?;
        let generation = self.generation().await?;
        self.node.names(generation, &catalogue).await
    }

    async fn submit(self: Rc<Self>) -> Result<(), Fault> {
        let generation = self.generation().await?;
        let timestamp = self.dictionary.host().now();
        let proposal = self.draft.borrow().proposed(generation, timestamp);
        self.node.commit(&proposal).await?;
        self.progress.set(Progress::Committed);
        Ok(())
    }

    async fn retry(self: Rc<Self>, fault: Fault) -> Result<(), Fault> {
        match fault.code {
            ErrorCode::TRANSACTION_TOO_OLD | ErrorCode::NOT_COMMITTED => {
                let (host, retries) = (self.dictionary.host(), self.retries.get());
                self.retries.set(retries + 1);
                let pause = f64::from(1i32.wrapping_shl(retries)) * FIRST_PAUSE * host.uniform();
                host.pause(pause, Priority::DEFAULT_DELAY).await?;
                self.reset();
                Ok(())
            }
            _ => Err(fault),
        }
    }

    fn known_generation(&self) -> Option<Generation> {
        let generation = self.generation.borrow();
        generation
            .as_ref()
            .and_then(Eventual::outcome)
            .and_then(|outcome| outcome.ok())
    }
}

impl<D: Dictionary, N: Node> ConfigTransaction for SingleTransaction<D, N> {
    fn read_version(self: Rc<Self>) -> Operation<Version> {
        let opening = self.generation();
        Box::pin(async move { opening.await.map(|generation| generation.committed) })
    }

    fn cached_read_version(&self) -> Option<Version> {
        self.known_generation()
            .map(|generation| generation.committed)
    }

    fn value(self: Rc<Self>, name: Bytes) -> Operation<Option<Bytes>> {
        Box::pin(self.look_up(name))
    }

    fn names(self: Rc<Self>, begin: Bytes, end: Bytes) -> Operation<Vec<Bytes>> {
        Box::pin(self.list(begin, end))
    }

    fn set(&self, name: &Bytes, value: &Bytes) -> Result<(), Fault> {
        let amendment = self.dictionary.setting(name, value)?;
        self.draft.borrow_mut().amend(amendment);
        Ok(())
    }

    fn clear(&self, name: &Bytes) -> Result<(), Fault> {
        let amendment = self.dictionary.clearing(name)?;
        self.draft.borrow_mut().amend(amendment);
        Ok(())
    }

    fn commit(self: Rc<Self>) -> Operation<()> {
        Box::pin(self.submit())
    }

    fn committed_version(&self) -> Option<Version> {
        match self.progress.get() {
            Progress::Drafting => None,
            Progress::Committed => self.known_generation().map(|generation| generation.live),
        }
    }

    fn size(&self) -> i64 {
        self.draft.borrow().size()
    }

    fn recover(self: Rc<Self>, fault: Fault) -> Operation<()> {
        Box::pin(self.retry(fault))
    }

    fn reset(&self) {
        drop(self.generation.take());
        self.draft.take();
        self.progress.set(Progress::Drafting);
    }

    fn start_over(&self) {
        self.retries.set(0);
        self.identity.set(None);
        self.reset();
    }

    fn identify(&self, identity: Identity) {
        self.identity.set(Some(identity));
    }
}
