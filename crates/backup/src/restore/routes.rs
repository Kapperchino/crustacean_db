use std::{collections::BTreeMap, ops::Bound};

use bytes::Bytes;
use crustacean_runtime::{event::Severity, host::Host};

use crate::{change::Change, trace::unsigned, uid::Uid};

const KEYS_END: &[u8] = b"\xff\xff";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Portion {
    pub applier: Uid,
    pub change: Change,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Routes(BTreeMap<Bytes, Uid>);

impl FromIterator<(Bytes, Uid)> for Routes {
    fn from_iter<I: IntoIterator<Item = (Bytes, Uid)>>(routes: I) -> Self {
        Self(routes.into_iter().collect())
    }
}

impl Routes {
    pub fn appliers(&self) -> impl Iterator<Item = Uid> {
        self.0.values().copied()
    }

    pub fn bounds(&self) -> impl Iterator<Item = (&Bytes, &Uid)> {
        self.0.iter()
    }

    pub fn describe(&self, host: &impl Host, batch: i64) {
        let event = || {
            unsigned(Severity::Info, c"FastRestoreLogApplierKeyRange").detail(c"BatchIndex", batch)
        };
        host.report(event().detail(c"ApplierKeyRangeNum", self.0.len()));
        self.0.iter().for_each(|(bound, applier)| {
            host.report(
                event()
                    .detail(c"KeyRangeLowerBound", bound)
                    .detail(c"Applier", *applier),
            );
        });
    }

    pub fn applier_of(&self, key: &Bytes) -> Uid {
        let (_, applier) = self
            .0
            .range(..=key.clone())
            .next_back()
            .expect("the first route begins at the empty key");
        *applier
    }

    pub fn split(&self, clear: &Change) -> Vec<Portion> {
        let (begin, end) = (&clear.first, &clear.second);
        let opening = self.0.range(..=begin.clone()).next_back();
        let later = (Bound::Excluded(begin), Bound::Unbounded);
        let routes: Vec<(&Bytes, &Uid)> = opening
            .into_iter()
            .chain(self.0.range::<Bytes, _>(later))
            .take_while(|(start, _)| *start < end)
            .collect();
        let limits = routes
            .iter()
            .skip(1)
            .map(|(start, _)| (*start).clone())
            .chain([end.clone().min(Bytes::from_static(KEYS_END))]);
        routes
            .iter()
            .zip(limits)
            .map(|((start, applier), limit)| Portion {
                applier: **applier,
                change: Change {
                    kind: clear.kind,
                    first: (*start).max(begin).clone(),
                    second: limit,
                },
            })
            .collect()
    }
}
