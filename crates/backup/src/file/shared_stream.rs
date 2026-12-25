use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::fault::Fault;

use crate::{
    database::{Row, Transaction},
    file::logs::DESTINATIONS,
    wire::{Reader, Writer},
};

const SHARED_MUTATIONS: u64 = 0x0fdb_00a4_6001_0000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SharedStream(KeyRange);

impl SharedStream {
    pub fn of(ranges: &[KeyRange], standard: &[KeyRange]) -> Option<Self> {
        match ranges {
            [range] => Some(Self(range.clone())),
            _ if is_standard(ranges, standard) => Some(Self::of_standard()),
            _ => None,
        }
    }

    fn of_standard() -> Self {
        let everything = KeyRange::new(Bytes::new(), Bytes::new());
        Self(everything.expect("an empty range begins where it ends"))
    }

    pub fn key(&self) -> Bytes {
        Writer::starting_with(DESTINATIONS)
            .u64(SHARED_MUTATIONS)
            .range(&self.0)
            .finish()
    }

    pub async fn find(
        &self,
        transaction: &impl Transaction,
        rows: usize,
    ) -> Result<Option<Bytes>, Fault> {
        let known = KeyRange::starting_with(Bytes::from_static(DESTINATIONS));
        let rows: Vec<Row> = transaction.scan(&known, rows).await?.into();
        let found = rows
            .into_iter()
            .map(|row| Ok((self.is_at(&row)?, row.value)))
            .find(|found| !matches!(found, Ok((false, _))))
            .transpose()?;
        Ok(found.map(|(_, destination)| destination))
    }

    fn is_at(&self, row: &Row) -> Result<bool, Fault> {
        let range = Reader::versioned(&row.key[DESTINATIONS.len()..])?.range()?;
        Ok(range == self.0)
    }
}

fn is_standard(ranges: &[KeyRange], standard: &[KeyRange]) -> bool {
    ranges.len() == standard.len() && standard.iter().all(|range| ranges.contains(range))
}
