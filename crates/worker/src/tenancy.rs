use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::{Host, Operation, Setting},
    priority::Priority,
};
use crustacean_wire::uid::Uid;

use crate::{disk_store::TESTING_STORAGE, engine::Engine};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteStores {
    Allowed,
    Forbidden,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Occasion {
    Start,
    Reboot,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lodging {
    SameProcess,
    OwnProcess,
}

impl Lodging {
    pub fn chosen(
        host: &impl Host,
        remote: RemoteStores,
        engine: Engine,
        occasion: Occasion,
    ) -> Self {
        match (remote, host.setting(), engine, occasion) {
            (RemoteStores::Forbidden, _, _, _)
            | (_, Setting::Simulated, Engine::RocksDb, _)
            | (_, Setting::Simulated, Engine::ShardedRocksDb, Occasion::Start) => Self::SameProcess,
            (_, Setting::Real, _, _) => Self::OwnProcess,
            (_, Setting::Simulated, _, _) => match host.uniform() < 0.5 {
                true => Self::OwnProcess,
                false => Self::SameProcess,
            },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Enlistment {
    Added { cleaners: usize },
    Known,
}

pub trait Premises {
    fn file_name(&self) -> Result<String, Fault>;
    fn move_in(&self);
    fn move_out(&self);
    fn enlist_cleaner(&self) -> Enlistment;
    fn expect_reopening(&self);
    fn reopen(&self, lodging: Lodging) -> Result<(), Fault>;
    fn restart(&self) -> Result<Operation<()>, Fault>;
}

pub struct Tenant {
    pub id: Uid,
    pub file: String,
    pub engine: Engine,
}

impl Tenant {
    pub fn event(&self, event: Event) -> Event {
        event.by(Reporter::Entity([self.id.first, self.id.second]))
    }
}

struct Tenancy<'a, H: Host, P: Premises> {
    host: &'a H,
    tenant: &'a Tenant,
    premises: &'a P,
}

impl<'a, H: Host, P: Premises> Tenancy<'a, H, P> {
    fn begin(host: &'a H, tenant: &'a Tenant, premises: &'a P) -> Self {
        host.report(tenant.event(Event::info(c"StorageServerAddedToRunningStorage")));
        premises.move_in();
        Self {
            host,
            tenant,
            premises,
        }
    }

    fn enlisted(&self) -> Option<Event> {
        match self.premises.file_name() {
            Err(fault) => Some(
                Event::info(c"SkipStorageCleaner")
                    .because(fault)
                    .detail(c"File", self.tenant.file.clone()),
            ),
            Ok(name) if name.starts_with(TESTING_STORAGE) => None,
            Ok(_) => match self.premises.enlist_cleaner() {
                Enlistment::Known => None,
                Enlistment::Added { cleaners } => {
                    Some(Event::info(c"AddStorageCleaner").detail(c"Size", cleaners))
                }
            },
        }
    }
}

impl<H: Host, P: Premises> Drop for Tenancy<'_, H, P> {
    fn drop(&mut self) {
        self.premises.move_out();
        self.host.report(
            self.tenant
                .event(Event::info(c"StorageServerRemoveFromRunningStorage")),
        );
        self.enlisted()
            .into_iter()
            .for_each(|event| self.host.report(self.tenant.event(event)));
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    Over(Result<(), Fault>),
    Reboot(Reboot),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reboot {
    Server,
    ServerAndStore,
}

impl From<Result<(), Fault>> for Ending {
    fn from(outcome: Result<(), Fault>) -> Self {
        match outcome.map_err(|fault| fault.code) {
            Err(ErrorCode::PLEASE_REBOOT) => Self::Reboot(Reboot::Server),
            Err(ErrorCode::PLEASE_REBOOT_KV_STORE) => Self::Reboot(Reboot::ServerAndStore),
            _ => Self::Over(outcome),
        }
    }
}

pub struct House<P> {
    pub premises: P,
    pub remote: RemoteStores,
    pub reboot_delay: f64,
}

impl<P: Premises> House<P> {
    async fn rebooted(
        &self,
        host: &impl Host,
        tenant: &Tenant,
        reboot: Reboot,
    ) -> Result<Operation<()>, Fault> {
        let store = i64::from(reboot == Reboot::ServerAndStore);
        let requested =
            Event::info(c"StorageServerRequestedReboot").detail(c"RebootStorageEngine", store);
        host.report(tenant.event(requested));
        match reboot {
            Reboot::Server => {}
            Reboot::ServerAndStore => {
                self.premises.expect_reopening();
                host.pause(self.reboot_delay, Priority::DEFAULT_DELAY)
                    .await?;
                self.premises.reopen(Lodging::chosen(
                    host,
                    self.remote,
                    tenant.engine,
                    Occasion::Reboot,
                ))?;
            }
        }
        self.premises.restart()
    }

    pub async fn keep(
        self,
        host: impl Host,
        tenant: Tenant,
        mut work: Operation<()>,
    ) -> Result<(), Fault> {
        let _tenancy = Tenancy::begin(&host, &tenant, &self.premises);
        let mut ending = Ending::from((&mut work).await);
        while let Ending::Reboot(reboot) = ending {
            work = self.rebooted(&host, &tenant, reboot).await?;
            ending = Ending::from((&mut work).await);
        }
        match ending {
            Ending::Over(outcome) => outcome,
            Ending::Reboot(_) => Err(Fault::violated("a reboot is followed by another ending")),
        }
    }
}
