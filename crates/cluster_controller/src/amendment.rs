use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, Row, Transaction};
use crustacean_core::key::KeyRange;
use crustacean_runtime::fault::Fault;

use crate::{
    incumbents::Stage,
    records::{Connection, Records, Whole},
    refusal::Refusal,
    vigil::{Renewal, Vigil},
};

const CONFIGURATION: &[u8] = b"\xff/conf/";
const WATCHED: [&[u8]; 5] = [
    b"\xff/moveKeysLock/Owner",
    b"\xff/conf/excluded",
    b"\xff/conf/failed",
    b"\xff/conf/excluded_locality",
    b"\xff/conf/failed_locality",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Amendment {
    Unneeded,
    Needed,
}

pub trait Constitution: Records {
    fn propose(&self, rows: &[Row]) -> Result<Amendment, Fault>;
    fn stage(&self) -> Stage;
    fn resign(&self);
    fn amend(&self);
}

pub async fn watch_configuration(constitution: impl Constitution) -> Result<(), Fault> {
    let vigil = Vigil {
        keys: WATCHED.map(Bytes::from_static).to_vec(),
        privileges: &[Privilege::SystemKeys],
        renewal: Renewal::Replacement,
    };
    let database = constitution.database(Connection::Server);
    database.discard_unbound(Dialect::ReadsItsWrites);
    vigil
        .keep(
            &database,
            async |transaction| {
                let limit = constitution.row_limit();
                let range = KeyRange::starting_with(Bytes::from_static(CONFIGURATION));
                let rows = transaction.scan(&range, limit).await?;
                let Whole(rows) = Whole::new(rows, limit)?;
                consider(&constitution, &rows)
            },
            |()| {},
        )
        .await
}

fn consider(constitution: &impl Constitution, rows: &[Row]) -> Result<(), Fault> {
    match (constitution.propose(rows)?, constitution.stage()) {
        (Amendment::Unneeded, _) => Ok(()),
        (Amendment::Needed, Stage::AllLogsRecruited | Stage::FullyRecovered) => {
            constitution.amend();
            Ok(())
        }
        (Amendment::Needed, _) => {
            constitution.resign();
            Err(Refusal::Restart.into())
        }
    }
}
