use std::rc::Rc;

use crustacean_backup::database::{Privilege, Transaction, transact};
use crustacean_native_database::database::NativeDatabase;
use crustacean_runtime::{event::Event, fault::Fault, host::Host, priority::Priority};
use crustacean_wire::interface::{settings::StoreKind, worker::ProcessClass};

use crate::{class::Class, household::Household};

const LOG_ENGINE: &[u8] = b"\xff/conf/log_engine";
const ISSUE: &str = "log_engine_is_not_redwood";
const RETRY: f64 = 5.0;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Standing {
    #[default]
    Offered,
    Withdrawn,
}

impl Standing {
    pub fn after_refusal(class: Class) -> Self {
        match class {
            Class::Log | Class::Transaction => Self::Withdrawn,
            _ => Self::Offered,
        }
    }

    pub fn class(self, class: ProcessClass) -> ProcessClass {
        match self {
            Self::Offered => class,
            Self::Withdrawn => Class::Coordinator.chosen(),
        }
    }

    pub fn issue(self) -> Option<&'static str> {
        match self {
            Self::Offered => None,
            Self::Withdrawn => Some(ISSUE),
        }
    }
}

async fn wanted(database: &NativeDatabase) -> Result<Standing, Fault> {
    let engine = transact(database, async |transaction| {
        transaction.claim(Privilege::SystemKeys)?;
        transaction.claim(Privilege::ReadLockAware)?;
        transaction.get(LOG_ENGINE).await
    });
    let redwood = (StoreKind::SsdRedwoodV1 as u32).to_string();
    Ok(match engine.await? {
        Some(engine) if engine == redwood => Standing::Offered,
        _ => Standing::Withdrawn,
    })
}

pub async fn offer_again(household: Rc<Household>) -> Result<(), Fault> {
    loop {
        household.logs.next_change().await?;
        let database =
            NativeDatabase::open_for_server(&household.network, household.cluster_file.clone())?;
        while household.logs.get() == Standing::Withdrawn {
            household
                .host()
                .pause(RETRY, Priority::DEFAULT_DELAY)
                .await?;
            let standing = wanted(&database).await?;
            household.logs.set(standing);
        }
        database.close();
        household
            .host()
            .report(Event::info(c"LogServiceOffered").unnamed());
    }
}
