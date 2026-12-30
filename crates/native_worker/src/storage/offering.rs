use std::rc::Rc;

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction, transact};
use crustacean_native_database::database::NativeDatabase;
use crustacean_runtime::{event::Event, fault::Fault, host::Host, priority::Priority};
use crustacean_wire::interface::settings::StoreKind;

use crate::{household::Household, log::standing::Standing, suitability::StorageTrial};

const STORAGE_ENGINE: &[u8] = b"\xff/conf/storage_engine";
const ENCRYPTION: &[u8] = b"\xff/conf/encryption_at_rest_mode";
const UNENCRYPTED: &[u8] = b"0";
const ISSUE: &str = "storage_engine_is_not_redwood";
const RETRY: f64 = 5.0;

pub fn issue(standing: Standing) -> Option<&'static str> {
    match standing {
        Standing::Offered => None,
        Standing::Withdrawn => Some(ISSUE),
    }
}

#[derive(Default)]
struct Settings {
    engine: Bytes,
    encryption: Option<Bytes>,
}

fn playable(trial: StorageTrial, settings: &Settings) -> Standing {
    let is = |kind: StoreKind| (kind as u32).to_string() == settings.engine;
    let is_memory = trial == StorageTrial::MemoryToo && is(StoreKind::Memory);
    let is_encrypted = settings
        .encryption
        .as_ref()
        .is_some_and(|mode| mode != UNENCRYPTED);
    match (is(StoreKind::SsdRedwoodV1) || is_memory) && !is_encrypted {
        true => Standing::Offered,
        false => Standing::Withdrawn,
    }
}

async fn wanted(database: &NativeDatabase, trial: StorageTrial) -> Result<Standing, Fault> {
    let settings = transact(database, async |transaction| {
        transaction.claim(Privilege::SystemKeys)?;
        transaction.claim(Privilege::ReadLockAware)?;
        Ok(Settings {
            engine: transaction.get(STORAGE_ENGINE).await?.unwrap_or_default(),
            encryption: transaction.get(ENCRYPTION).await?,
        })
    });
    Ok(playable(trial, &settings.await?))
}

pub async fn offer_again(household: Rc<Household>) -> Result<(), Fault> {
    let database =
        NativeDatabase::open_for_server(&household.network, household.cluster_file.clone())?;
    let trial = household.company.storage;
    loop {
        household.storage.next_change().await?;
        while household.storage.get() == Standing::Withdrawn {
            household
                .host()
                .pause(RETRY, Priority::DEFAULT_DELAY)
                .await?;
            let standing = wanted(&database, trial).await?;
            household.storage.set(standing);
        }
        household
            .host()
            .report(Event::info(c"StorageServiceOffered").unnamed());
    }
}
