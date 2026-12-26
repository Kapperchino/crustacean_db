use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, protocol::Direction, version::Version};
use crustacean_runtime::{fault::Fault, host::Host};

use crate::{
    database::{Database, Dialect, Rows, Selection, Transaction, persevere},
    file::{
        depot::ACCESS,
        restoring::locking::claim_access,
        schema::{Directory, Stored},
    },
};

pub const UNDATED: Fault = Fault::genuine(ErrorCode(2300));

const MOMENTS: &[u8] = b"\xff\x02/timeKeeper/map/";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Moment {
    epochs: i64,
    version: Version,
}

impl Moment {
    async fn nearest(
        transaction: &impl Transaction,
        since: i64,
        until: i64,
        direction: Direction,
    ) -> Result<Option<Self>, Fault> {
        let moments = Directory::<i64, Version>::at(Bytes::from_static(MOMENTS));
        let range =
            KeyRange::new(moments.key(&since), moments.key(&until)).map_err(Fault::genuine)?;
        let selection = Selection {
            rows: Some(1),
            direction,
            ..Selection::from(&range)
        };
        let (Rows::Complete(rows) | Rows::Limited(rows)) =
            transaction.select_properties(&selection).await?;
        rows.first()
            .map(|row| {
                Ok(Self {
                    epochs: i64::unpacked(&row.key.slice(MOMENTS.len()..))?,
                    version: Version::unpacked(&row.value)?,
                })
            })
            .transpose()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Search {
    Between(i64, i64),
    Found(Moment),
    Nothing,
}

pub async fn epochs_of(
    host: &impl Host,
    transaction: &impl Transaction,
    version: Version,
    versions_per_second: i64,
) -> Result<Option<i64>, Fault> {
    let mut search = Search::Between(0, host.now() as i64);
    claim_access(transaction)?;
    while let Search::Between(least, most) = search {
        let middle = (least + most + 1) / 2;
        let found = Moment::nearest(transaction, least, middle, Direction::Reverse).await?;
        search = match found {
            Some(moment) if version < moment.version => Search::Between(least, moment.epochs),
            Some(moment) if moment.epochs == least => Search::Found(moment),
            Some(moment) => Search::Between(moment.epochs, most),
            None if middle != least => Search::Between(middle, most),
            None => Moment::nearest(transaction, 0, host.now() as i64, Direction::Forward)
                .await?
                .map_or(Search::Nothing, Search::Found),
        };
    }
    Ok(match search {
        Search::Found(moment) => {
            Some(moment.epochs + (version.0 - moment.version.0) / versions_per_second)
        }
        _ => None,
    })
}

pub async fn version_at<D: Database>(
    database: &D,
    epochs: i64,
    versions_per_second: i64,
) -> Result<Version, Fault> {
    let transaction = database.begin(Dialect::ReadsItsWrites);
    persevere(&transaction, &ACCESS, async |transaction| {
        let earlier = Moment::nearest(transaction, 0, epochs, Direction::Reverse).await?;
        let moment = match earlier {
            Some(moment) => moment,
            None => Moment::nearest(transaction, epochs, i64::MAX, Direction::Forward)
                .await?
                .ok_or(UNDATED)?,
        };
        let since = (epochs - moment.epochs) * versions_per_second;
        Ok(Version((moment.version.0 + since).max(0)))
    })
    .await
}
