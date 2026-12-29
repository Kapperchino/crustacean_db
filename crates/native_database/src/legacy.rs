use bytes::Bytes;
use crustacean_core::{error::ErrorCode, protocol::Row};
use crustacean_native_client::entrance::Legacy;
use crustacean_read_your_writes::page::Page;
use crustacean_runtime::fault::Fault;
use crustacean_wire::domain::Flag;

use crate::{
    database::NativeDatabase,
    errands::{Restart, Workman, worker_rows},
    record::Origin,
    status::document,
};

const NO_MODULE: Fault = Fault::genuine(ErrorCode::SPECIAL_KEYS_NO_MODULE_FOUND);

pub async fn value(database: NativeDatabase, key: Legacy) -> Result<Option<Bytes>, Fault> {
    let record = database.record();
    match key {
        Legacy::Status => document(database).await.map(Some),
        Legacy::ConnectionString => Ok(Some(record.cluster().connection())),
        Legacy::ClusterFile => Ok(Some(match record.origin() {
            Origin::Memory => Bytes::new(),
            Origin::File(path) => path.to_string_lossy().into_owned().into(),
        })),
        Legacy::WorkerInterfaces | Legacy::Reboot | Legacy::Suspend | Legacy::RebootAndCheck => {
            Err(NO_MODULE)
        }
    }
}

pub async fn workers(database: NativeDatabase) -> Result<Page, Fault> {
    let rows = worker_rows(database).await?.into_iter().map(|row| Row {
        key: row.key,
        value: row.value,
    });
    Ok(Page {
        rows: rows.collect::<Vec<_>>().into(),
        ..Page::default()
    })
}

pub fn command(
    database: &NativeDatabase,
    key: Legacy,
    listing: &[u8],
    seconds: f64,
) -> Result<(), Fault> {
    let restart = match key {
        Legacy::Suspend => Restart {
            check: Flag::Off,
            seconds: seconds as u32,
        },
        Legacy::RebootAndCheck => Restart {
            check: Flag::On,
            seconds: 0,
        },
        _ => Restart {
            check: Flag::Off,
            seconds: 0,
        },
    };
    Workman::read(listing).map(|worker| worker.restart(database, restart))
}
