use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_coordination::identity::Identity;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{
    client::{
        Catalogue, ConfigTransaction,
        ballot::Ballot,
        canvass::Canvass,
        nodes::{Directory, Errand, Nodes, Readers},
    },
    generation::Generation,
};

const DESCRIPTION: &[u8] = b"\xff\xff/description";
const FIRST_PAUSE: f64 = 0.01;
const RELOCATED: &[ErrorCode] = &[ErrorCode::COORDINATORS_CHANGED];
const DISTURBED: &[ErrorCode] = &[
    ErrorCode::COORDINATORS_CHANGED,
    ErrorCode::TIMED_OUT,
    ErrorCode::BROKEN_PROMISE,
];

struct Round<N: Nodes> {
    nodes: Rc<N>,
    canvass: Canvass<N>,
    ballot: Ballot<N>,
}

impl<N: Nodes> Round<N> {
    fn new(nodes: N, seen: Option<Version>) -> Self {
        let nodes = Rc::new(nodes);
        Self {
            canvass: Canvass::new(nodes.clone(), seen),
            ballot: Ballot::new(nodes.clone()),
            nodes,
        }
    }
}

pub struct QuorumTransaction<D: Directory> {
    directory: D,
    round: RefCell<Round<D::Nodes>>,
    retries: Cell<u32>,
}

impl<D: Directory> QuorumTransaction<D> {
    pub fn new(directory: D) -> Rc<Self> {
        Rc::new(Self {
            round: RefCell::new(Round::new(directory.nodes(), None)),
            directory,
            retries: Cell::default(),
        })
    }

    async fn generation(&self) -> Result<Generation, Fault> {
        let (host, patience) = (self.directory.host(), self.directory.patience());
        let agreeing = self.round.borrow().canvass.generation(host, patience);
        agreeing.await
    }

    async fn readers(
        &self,
        generation: Generation,
        errand: Errand,
    ) -> Result<<D::Nodes as Nodes>::Readers, Fault> {
        let gathering = {
            let round = self.round.borrow();
            let supporters = round.canvass.supporters(generation);
            round.nodes.gather(&supporters, errand)
        };
        gathering.await
    }

    async fn persevere<T>(
        &self,
        forgivable: &[ErrorCode],
        attempt: impl AsyncFn() -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        let is_forgivable = |outcome: &Result<T, Fault>| {
            outcome
                .as_ref()
                .is_err_and(|fault| forgivable.contains(&fault.code))
        };
        let mut outcome = attempt().await;
        while is_forgivable(&outcome) {
            self.reset();
            outcome = attempt().await;
        }
        outcome
    }

    async fn look_up(self: Rc<Self>, name: Bytes) -> Result<Option<Bytes>, Fault> {
        let key = self.directory.key(&name)?;
        let latest = RefCell::default();
        let found = self
            .persevere(DISTURBED, async || {
                let generation = self.generation().await?;
                let readers = Rc::new(self.readers(generation, Errand::Value).await?);
                let replaced = latest.replace(Some(readers.clone()));
                drop(replaced);
                readers.value(generation, &key).await
            })
            .await?;
        Ok(found.map(|setting| setting.packed))
    }

    async fn list(self: Rc<Self>, begin: Bytes, end: Bytes) -> Result<Vec<Bytes>, Fault> {
        let catalogue = Catalogue::listed_in(&begin, &end)?;
        let latest = RefCell::default();
        self.persevere(RELOCATED, async || {
            let generation = self.generation().await?;
            let readers = Rc::new(self.readers(generation, Errand::from(&catalogue)).await?);
            let replaced = latest.replace(Some(readers.clone()));
            drop(replaced);
            readers.names(generation, &catalogue).await
        })
        .await
    }

    async fn submit(self: Rc<Self>) -> Result<(), Fault> {
        self.persevere(RELOCATED, async || {
            let generation = self.generation().await?;
            let timestamp = self.directory.host().now();
            let voting = self.round.borrow().ballot.commit(generation, timestamp);
            voting.await
        })
        .await
    }

    async fn retry(self: Rc<Self>, fault: Fault) -> Result<(), Fault> {
        let (host, retries) = (self.directory.host(), self.retries.get());
        host.report(
            Event::info(c"ConfigIncrementOnError")
                .by(Reporter::Nobody)
                .because(fault)
                .detail(c"NumRetries", i64::from(retries)),
        );
        match fault.code {
            ErrorCode::TRANSACTION_TOO_OLD | ErrorCode::NOT_COMMITTED => {
                self.retries.set(retries + 1);
                let longest = self.directory.patience().longest_pause;
                let pause = f64::from(1i32.wrapping_shl(retries)) * FIRST_PAUSE * host.uniform();
                host.pause(pause.clamp(0.0, longest), Priority::DEFAULT_DELAY)
                    .await?;
                self.reset();
                Ok(())
            }
            _ => Err(fault),
        }
    }
}

impl<D: Directory> ConfigTransaction for QuorumTransaction<D> {
    fn read_version(self: Rc<Self>) -> Operation<Version> {
        Box::pin(async move {
            self.generation()
                .await
                .map(|generation| generation.committed)
        })
    }

    fn cached_read_version(&self) -> Option<Version> {
        let agreed = self.round.borrow().canvass.agreed();
        agreed.map(|generation| generation.committed)
    }

    fn value(self: Rc<Self>, name: Bytes) -> Operation<Option<Bytes>> {
        Box::pin(self.look_up(name))
    }

    fn names(self: Rc<Self>, begin: Bytes, end: Bytes) -> Operation<Vec<Bytes>> {
        Box::pin(self.list(begin, end))
    }

    fn set(&self, name: &Bytes, value: &Bytes) -> Result<(), Fault> {
        let round = self.round.borrow();
        match name.as_ref() {
            DESCRIPTION => round.ballot.describe(value.clone()),
            _ => round.ballot.amend(self.directory.setting(name, value)?),
        }
        Ok(())
    }

    fn clear(&self, name: &Bytes) -> Result<(), Fault> {
        let round = self.round.borrow();
        match name.as_ref() {
            DESCRIPTION => round.ballot.describe(Bytes::new()),
            _ => round.ballot.amend(self.directory.clearing(name)?),
        }
        Ok(())
    }

    fn commit(self: Rc<Self>) -> Operation<()> {
        Box::pin(self.submit())
    }

    fn committed_version(&self) -> Option<Version> {
        let round = self.round.borrow();
        let agreed = round.canvass.agreed();
        agreed
            .filter(|_| round.ballot.has_passed())
            .map(|generation| generation.live)
    }

    fn size(&self) -> i64 {
        self.round.borrow().ballot.size()
    }

    fn recover(self: Rc<Self>, fault: Fault) -> Operation<()> {
        Box::pin(self.retry(fault))
    }

    fn reset(&self) {
        let seen = self.round.borrow().canvass.seen();
        let fresh = Round::new(self.directory.nodes(), seen);
        let former = self.round.replace(fresh);
        drop(former);
    }

    fn start_over(&self) {
        self.retries.set(0);
        self.reset();
    }

    fn identify(&self, _identity: Identity) {}
}
