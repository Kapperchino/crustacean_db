use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};

use crate::multi_version::{Initialization, Origin, Protocol, Transition};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Opening {
    AtOnce,
    WhenReady,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Change {
    Ignore,
    Refresh,
    Disconnect,
    Connect,
    ConnectWhenReady,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Situation {
    pub initialization: Initialization,
    pub known: Option<Protocol>,
    pub next: Protocol,
    pub client: Option<Origin>,
    pub libraries_open: Opening,
}

impl Situation {
    pub fn change(&self) -> Change {
        let transition = Transition::between(self.known, self.next);
        match (self.initialization, transition, self.client) {
            (Initialization::Closed, ..) => Change::Ignore,
            (_, Transition::Upgrade, _) => Change::Refresh,
            (_, Transition::Switch, None) => Change::Disconnect,
            (_, Transition::Switch, Some(Origin::Loaded))
                if self.libraries_open == Opening::WhenReady =>
            {
                Change::ConnectWhenReady
            }
            (_, Transition::Switch, Some(_)) => Change::Connect,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Naming {
    ByConnection,
    ByCluster,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Held {
    Nothing,
    OwnVersion,
    OtherVersion,
}

pub trait SharedState: Host {
    fn naming(&self) -> Naming;
    fn read_name(&self) -> Operation<()>;
    fn recover(&self, fault: Fault) -> Operation<()>;
    fn held(&self) -> Held;
    fn create(&self);
    fn refuse(&self);
    fn join(&self) -> Operation<()>;
}

async fn read_name(shared: &impl SharedState) -> Result<(), Fault> {
    while let Err(fault) = shared.read_name().await {
        shared.recover(fault).await?;
    }
    Ok(())
}

pub async fn share(shared: impl SharedState) -> Result<(), Fault> {
    if shared.naming() == Naming::ByCluster {
        read_name(&shared).await?;
    }
    match shared.held() {
        Held::Nothing => {
            shared.create();
            Ok(())
        }
        Held::OwnVersion => shared.join().await,
        Held::OtherVersion => {
            shared.refuse();
            Ok(())
        }
    }
}
