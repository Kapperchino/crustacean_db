use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Privilege, Transaction, persevere},
    wire::{Reader, Writer},
};
use crustacean_core::version::Version;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
};

use crate::{
    records::{Connection, Records},
    vigil::{Renewal, Vigil},
};

const MANAGER_EPOCH: &[u8] = b"\xff\x02/blobManagerEpoch";
const RESTORE_COMMAND: &[u8] = b"\xff\x02/blobRestoreCommand/";
const GRANULES_ENABLED: &[u8] = b"\xff/conf/blob_granules_enabled";
const ENABLED: &[u8] = b"1";
const GRANULE_PROTOCOL: u64 = 0x0FDB_00B0_7101_0000;
const PRIVILEGES: &[Privilege] = &[Privilege::SystemKeys, Privilege::FirstInLine];

pub async fn claim_epoch(records: impl Records) -> Result<i64, Fault> {
    let database = records.database(Connection::Server);
    persevere(
        &database.begin(Dialect::ReadsItsWrites),
        PRIVILEGES,
        async |transaction| {
            let known = transaction.get(MANAGER_EPOCH).await?;
            let known = known.map(|known| Reader::versioned(&known)?.version());
            let epoch = known.transpose()?.map_or(1, |Version(known)| known + 1);
            let value = Writer::default().u64(GRANULE_PROTOCOL);
            transaction.set(MANAGER_EPOCH, &value.version(Version(epoch)).finish())?;
            transaction.commit().await?;
            records.host().report(
                Event::new(Severity::Debug, c"CCNextBlobManagerEpoch").detail(c"Epoch", epoch),
            );
            Ok(epoch)
        },
    )
    .await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Granules {
    Disabled,
    Enabled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Restoration {
    Requested,
    Running,
    Over,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Phase(pub i32);

impl Phase {
    const REQUESTED: i32 = 0;
    const DONE: i32 = 6;

    pub fn restoration(self) -> Restoration {
        match self.0 {
            Self::REQUESTED => Restoration::Requested,
            Self::DONE.. => Restoration::Over,
            _ => Restoration::Running,
        }
    }
}

pub trait GranuleDesk: Records {
    fn granules(&self) -> Granules;
    fn set_granules(&self, granules: Granules);
    fn set_restoration(&self, restoration: Restoration);
    fn phase(&self, command: &Bytes) -> Result<Phase, Fault>;
    fn begin_migration(&self) -> Operation<()>;
    fn halt(&self) -> Result<(), Fault>;
    fn refusal(&self) -> Bytes;
}

pub async fn watch_granules(desk: impl GranuleDesk) -> Result<(), Fault> {
    let vigil = Vigil {
        keys: vec![Bytes::from_static(GRANULES_ENABLED)],
        privileges: PRIVILEGES,
        renewal: Renewal::ResetBeforeAttempt,
    };
    vigil
        .keep(
            &desk.database(Connection::Server),
            async |transaction| {
                let configured = transaction.get(GRANULES_ENABLED).await?;
                let granules = configured.map(|configured| match configured.as_ref() {
                    ENABLED => Granules::Enabled,
                    _ => Granules::Disabled,
                });
                granules
                    .into_iter()
                    .for_each(|granules| desk.set_granules(granules));
                Ok(())
            },
            |()| {},
        )
        .await
}

pub fn restore_command() -> Bytes {
    Writer::starting_with(RESTORE_COMMAND)
        .text(b"")
        .text(b"\xff")
        .finish()
}

pub async fn watch_restores(desk: impl GranuleDesk) -> Result<(), Fault> {
    let key = restore_command();
    let vigil = Vigil {
        keys: vec![key.clone()],
        privileges: PRIVILEGES,
        renewal: Renewal::ResetBeforeAttempt,
    };
    vigil
        .keep(
            &desk.database(Connection::Server),
            async |transaction| match transaction.get(&key).await? {
                None => Ok(()),
                Some(command) => {
                    let restoration = obey(&desk, transaction, &command).await?;
                    desk.set_restoration(restoration);
                    Ok(())
                }
            },
            |()| {},
        )
        .await
}

async fn obey(
    desk: &impl GranuleDesk,
    transaction: &impl Transaction,
    command: &Bytes,
) -> Result<Restoration, Fault> {
    let phase = desk.phase(command)?;
    let event = Event::info(c"WatchBlobRestore").detail(c"Phase", i64::from(phase.0));
    desk.host().report(event);
    let restoration = phase.restoration();
    match (restoration, desk.granules()) {
        (Restoration::Running | Restoration::Over, _) => {}
        (Restoration::Requested, Granules::Enabled) => {
            desk.begin_migration().await?;
            desk.halt()?;
        }
        (Restoration::Requested, Granules::Disabled) => {
            desk.host()
                .report(Event::info(c"SkipBlobRestoreInitCommand"));
            transaction.set(&restore_command(), &desk.refusal())?;
        }
    }
    Ok(restoration)
}
