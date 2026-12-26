use bytes::Bytes;
use crustacean_backup::database::Transaction;
use crustacean_core::version::Version;
use crustacean_runtime::fault::Fault;
use futures::{
    FutureExt,
    future::{Either, select},
};

use crate::{
    desk::{Desk, Draft, Place, Presence},
    switches::{Chosen, Switches},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Subject {
    Undecided,
    Data,
    Configuration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Description {
    Settled,
    Owed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Scope {
    Single,
    Open(Switches),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Extent {
    Single,
    Open,
}

pub struct Session<D: Desk> {
    pub desk: D,
    pub subject: Subject,
    pub description: Description,
    pub tenant: Option<Bytes>,
    scope: Scope,
    switches: Switches,
    data: Option<D::Transaction>,
    configuration: Option<D::Transaction>,
}

fn applied<X: Draft>(switches: &Switches, transaction: X) -> Result<X, Fault> {
    switches
        .enabled()
        .try_for_each(|chosen| transaction.choose(&chosen))?;
    Ok(transaction)
}

pub async fn interruptible<D: Desk, T>(
    desk: &D,
    work: impl Future<Output = Result<T, Fault>>,
) -> Result<T, Fault> {
    match select(work.boxed_local(), desk.interrupted()).await {
        Either::Left((outcome, _)) => outcome,
        Either::Right((interrupted, _)) => interrupted.and(Err(Fault::CANCELLED)),
    }
}

impl<D: Desk> Session<D> {
    pub fn new(desk: D) -> Self {
        Self {
            desk,
            subject: Subject::Undecided,
            description: Description::Settled,
            tenant: None,
            scope: Scope::Single,
            switches: Switches::default(),
            data: None,
            configuration: None,
        }
    }

    pub fn extent(&self) -> Extent {
        match self.scope {
            Scope::Single => Extent::Single,
            Scope::Open(_) => Extent::Open,
        }
    }

    pub fn switches(&self) -> &Switches {
        match &self.scope {
            Scope::Single => &self.switches,
            Scope::Open(switches) => switches,
        }
    }

    fn switches_mut(&mut self) -> &mut Switches {
        match &mut self.scope {
            Scope::Single => &mut self.switches,
            Scope::Open(switches) => switches,
        }
    }

    fn renewed(
        &self,
        known: Option<&D::Transaction>,
        place: Place,
    ) -> Result<D::Transaction, Fault> {
        match (known, self.extent()) {
            (Some(known), Extent::Open) => Ok(known.clone()),
            (_, Extent::Single) | (None, Extent::Open) => {
                applied(self.switches(), self.desk.begin(place))
            }
        }
    }

    fn tenant_or(&self, place: Place) -> Place {
        self.tenant.as_ref().map_or(place, |_| Place::Tenant)
    }

    pub fn transaction(&mut self) -> Result<D::Transaction, Fault> {
        let place = self.tenant_or(Place::Cluster);
        let transaction = self.renewed(self.data.as_ref(), place)?;
        Ok(self.data.insert(transaction).clone())
    }

    pub fn latest(&self) -> Option<D::Transaction> {
        self.data.clone()
    }

    pub fn management(&mut self) -> Result<D::Transaction, Fault> {
        let transaction = self.renewed(self.data.as_ref(), Place::Cluster)?;
        Ok(self.data.insert(transaction).clone())
    }

    pub fn configuration(&mut self) -> Result<D::Transaction, Fault> {
        let place = self.tenant_or(Place::Configuration);
        let transaction = self.renewed(self.configuration.as_ref(), place)?;
        Ok(self.configuration.insert(transaction).clone())
    }

    pub fn open(&mut self) -> Result<(), Fault> {
        self.scope = Scope::Open(self.switches.clone());
        self.subject = Subject::Undecided;
        self.data = None;
        self.transaction().map(drop)
    }

    pub fn close(&mut self) {
        self.scope = Scope::Single;
    }

    pub fn roll_back(&mut self) -> Result<(), Fault> {
        self.close();
        let switches = &self.switches;
        self.data
            .iter()
            .try_for_each(|transaction| applied(switches, transaction.clone()).map(drop))
    }

    pub fn finished(&self) -> Option<D::Transaction> {
        match self.subject {
            Subject::Data => self.data.clone(),
            Subject::Undecided | Subject::Configuration => {
                self.configuration.clone().or_else(|| self.data.clone())
            }
        }
    }

    pub fn describe(&self, description: &[u8]) -> Result<(), Fault> {
        const DESCRIPTION: &[u8] = b"\xff\xff/description";
        self.configuration
            .iter()
            .try_for_each(|transaction| transaction.set(DESCRIPTION, description))
    }

    pub fn reset(&mut self) -> Result<(), Fault> {
        match self.subject {
            Subject::Configuration => self
                .configuration
                .iter()
                .try_for_each(|transaction| transaction.reset())?,
            Subject::Undecided | Subject::Data => {
                self.data
                    .iter()
                    .try_for_each(|transaction| transaction.reset())?;
                self.scope = Scope::Open(self.switches.clone());
                let switches = &self.switches;
                self.data
                    .iter()
                    .try_for_each(|transaction| applied(switches, transaction.clone()).map(drop))?;
            }
        }
        self.description = Description::Settled;
        self.subject = Subject::Undecided;
        Ok(())
    }

    pub fn claim(&mut self, wanted: Subject) -> Result<(), Subject> {
        match (self.extent(), self.subject) {
            (Extent::Single, _) => Ok(()),
            (Extent::Open, Subject::Undecided) => {
                self.subject = wanted;
                Ok(())
            }
            (Extent::Open, subject) if subject == wanted => Ok(()),
            (Extent::Open, subject) => Err(subject),
        }
    }

    pub fn enable(&mut self, chosen: Chosen) -> Result<(), Fault> {
        if let (Extent::Open, Some(transaction)) = (self.extent(), &self.data) {
            transaction.choose(&chosen)?;
        }
        self.switches_mut().enable(chosen);
        Ok(())
    }

    pub fn disable(&mut self, code: i32) {
        self.switches_mut().disable(code);
    }

    pub async fn commit(&self, transaction: &D::Transaction) -> Result<(), Fault> {
        interruptible(&self.desk, transaction.commit()).await?;
        match transaction.committed_version() {
            Version(-1) => self.desk.tell("Nothing to commit\n"),
            Version(version) => self.desk.tell(&format!("Committed ({version})\n")),
        }
        Ok(())
    }

    pub async fn commit_single(&self, transaction: &D::Transaction) -> Result<(), Fault> {
        match self.extent() {
            Extent::Single => self.commit(transaction).await,
            Extent::Open => Ok(()),
        }
    }

    pub async fn enter(&mut self, name: &Bytes) -> Result<Presence, Fault> {
        let presence = interruptible(&self.desk, self.desk.enter_tenant(name)).await?;
        if presence == Presence::Known {
            self.tenant = Some(name.clone());
        }
        Ok(presence)
    }

    pub fn leave(&mut self) {
        self.desk.leave_tenant();
        self.tenant = None;
    }
}
