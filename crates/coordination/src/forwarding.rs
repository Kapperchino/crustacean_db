use std::{collections::BTreeMap, ops::Range};

use bytes::Bytes;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    codec::Coded,
    leader::Leader,
    store::{Row, Store},
};

pub const ADDRESSES: Prefix = Prefix(b"\xfffwd");
const TIMES: Prefix = Prefix(b"\xfffwdTime");

#[derive(Clone, Copy)]
pub struct Prefix(&'static [u8]);

impl Prefix {
    fn range(self) -> Range<Bytes> {
        let end = self
            .0
            .split_last()
            .map(|(last, rest)| [rest, &[last + 1]].concat())
            .unwrap_or_default();
        Bytes::from_static(self.0)..end.into()
    }

    pub fn with(self, key: &Bytes) -> Bytes {
        [self.0, key].concat().into()
    }

    pub fn stripped(self, key: &Bytes) -> Option<Bytes> {
        key.starts_with(self.0).then(|| key.slice(self.0.len()..))
    }
}

pub struct Forwarding {
    addresses: BTreeMap<Bytes, Leader>,
    times: BTreeMap<Bytes, f64>,
    patience: f64,
}

impl Forwarding {
    pub fn empty(patience: f64) -> Self {
        Self {
            addresses: BTreeMap::new(),
            times: BTreeMap::new(),
            patience,
        }
    }

    pub async fn stored(store: &impl Store, patience: f64) -> Result<Self, Fault> {
        let addresses = store.scan(ADDRESSES.range());
        let times = store.scan(TIMES.range());
        let (addresses, times) = futures::future::try_join(addresses, times).await?;
        Ok(Self {
            addresses: addresses
                .into_iter()
                .filter_map(|Row { key, value }| {
                    Some((ADDRESSES.stripped(&key)?, Leader::elsewhere(value)))
                })
                .collect(),
            times: times
                .into_iter()
                .filter_map(|Row { key, value }| Some((TIMES.stripped(&key)?, value)))
                .map(|(key, time)| Ok((key, f64::decoded(time)?)))
                .collect::<Result<_, Fault>>()?,
            patience,
        })
    }

    pub fn find(&self, key: &Bytes, host: &impl Host) -> Option<Leader> {
        let address = self.addresses.get(key)?;
        let age = self.times.get(key).map(|time| host.now() - time);
        age.filter(|age| *age > self.patience)
            .into_iter()
            .for_each(|age| {
                host.report(
                    Event::new(Severity::Alarm, c"AccessOldForward")
                        .detail(c"ForwardSetSecondsAgo", age)
                        .detail(c"ForwardClusterKey", key),
                );
            });
        Some(address.clone())
    }

    pub fn record(
        &mut self,
        key: &Bytes,
        connection: &Bytes,
        now: f64,
        store: &impl Store,
    ) -> Result<(), Fault> {
        self.addresses
            .insert(key.clone(), Leader::elsewhere(connection.clone()));
        self.times.insert(key.clone(), now);
        store.set(&ADDRESSES.with(key), connection)?;
        store.set(&TIMES.with(key), &now.encoded().into())
    }
}
