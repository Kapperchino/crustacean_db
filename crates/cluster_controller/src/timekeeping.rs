use bytes::Bytes;
use crustacean_backup::{
    config::packed_number,
    database::{Database, Dialect, Privilege, Transaction, persevere},
    uid::Uid,
    wire::Writer,
};
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::{Host, Setting},
    priority::Priority,
};

use crate::{
    records::{Connection, Records},
    refusal::Refusal,
};

const FORMAT: &[u8] = b"\xff\x02/timeKeeper/version";
const CURRENT_FORMAT: &[u8] = b"1";
const DISABLED: &[u8] = b"\xff\x02/timeKeeper/disable";
const MOMENTS: &[u8] = b"\xff\x02/timeKeeper/map/";
const PRIVILEGES: &[Privilege] = &[
    Privilege::SystemKeys,
    Privilege::LockAware,
    Privilege::FirstInLine,
];

#[derive(Clone, Copy, Debug)]
pub struct Chronology {
    pub interval: i64,
    pub moments: i64,
}

pub trait Chronicle: Records {
    fn trace(
        &self,
        transaction: &<Self::Database as Database>::Transaction,
        id: Uid,
    ) -> Result<(), Fault>;
}

fn moment(second: i64) -> Bytes {
    Writer::starting_with(MOMENTS)
        .bytes(&packed_number(second))
        .finish()
}

impl Chronology {
    fn expired(self, now: i64) -> Result<Option<KeyRange>, Refusal> {
        let oldest = now - self.interval * self.moments;
        let range = (oldest > 0).then(|| KeyRange::new(moment(0), moment(oldest)));
        range.transpose().map_err(|_| {
            Refusal::contradiction("the moments of the time keeper are stored in their order")
        })
    }

    pub async fn keep(self, chronicle: impl Chronicle) -> Result<(), Fault> {
        let host = chronicle.host();
        let database = chronicle.database(Connection::Server);
        host.report(Event::info(c"TimeKeeperStarted").by(Reporter::Nobody));
        persevere(
            &database.begin(Dialect::ReadsItsWrites),
            PRIVILEGES,
            async |transaction| {
                transaction.set(FORMAT, CURRENT_FORMAT)?;
                transaction.commit().await
            },
        )
        .await?;
        let mut transaction = database.begin(Dialect::ReadsItsWrites);
        loop {
            persevere(&transaction, &[], async |transaction| {
                self.record(&chronicle, transaction).await
            })
            .await?;
            host.pause(self.interval as f64, Priority::DEFAULT_DELAY)
                .await?;
            transaction = database.begin(Dialect::ReadsItsWrites);
        }
    }

    async fn record<C: Chronicle>(
        self,
        chronicle: &C,
        transaction: &<C::Database as Database>::Transaction,
    ) -> Result<(), Fault> {
        let id = chronicle.unique_id();
        let setting = chronicle.host().setting();
        match setting {
            Setting::Simulated => {}
            Setting::Real => chronicle.trace(transaction, id)?,
        }
        PRIVILEGES
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        match transaction.get(DISABLED).await? {
            Some(_) => Ok(()),
            None => {
                let version = transaction.read_version().await?;
                let now = chronicle.host().now() as i64;
                transaction.set(&moment(now), &packed_number(version.0))?;
                match setting {
                    Setting::Simulated => {}
                    Setting::Real => chronicle.host().report(
                        Event::info(c"TimeKeeperCommit")
                            .by(Reporter::Entity(id.0))
                            .detail(c"Version", version.0),
                    ),
                }
                let expired = self.expired(now)?;
                expired
                    .iter()
                    .try_for_each(|expired| transaction.clear(expired))?;
                transaction.commit().await
            }
        }
    }
}
