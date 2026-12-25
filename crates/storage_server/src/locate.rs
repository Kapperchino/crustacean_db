use std::{
    future::{Future, poll_fn},
    pin::pin,
    task::Poll,
};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, selector::KeySelector, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Site},
};
use crustacean_storage::table::{Extent, Order};
use futures::future::maybe_done;

use crate::{
    clock::{Place, still_kept},
    gather::{Gathered, Limits, Section, gather},
    scan::Stored,
    seek::{Landing, Room, Seek},
    visit::{Sampling, Tray, Visit},
};

const SHORT_SEARCH: Site = Site {
    component: "storage server search",
    number: 1,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Located {
    pub key: Bytes,
    pub offset: i32,
}

impl Located {
    pub fn is_in_reach(&self) -> bool {
        matches!(self.offset, 0 | 1)
    }
}

pub struct Search<'a, V: Visit> {
    pub visit: &'a V,
    pub version: Version,
    pub within: KeyRange,
    pub parent: Option<&'a V::Span>,
}

impl<V: Visit> Search<'_, V> {
    pub async fn locate(&self, selector: &KeySelector) -> Result<Located, Fault> {
        selector
            .starts_within(&self.within)
            .then_some(())
            .ok_or_else(|| Fault::violated("a selector starts in the range it is resolved in"))?;
        still_kept(self.visit, self.version)
            .map_err(|_| Fault::violated("a selector is resolved at a kept version"))?;
        let span = self.visit.span(Place::Locate, self.parent);
        let mut seek = Seek::new(selector.clone(), self.within.clone());
        let first = self.read(&seek, self.first_bytes(&seek), &span).await?;
        let (found, landing) = match seek.settle(first.tray.rows(), first.left.extent()) {
            Landing::ReadAgain => {
                let pair = self.read(&seek, i32::MAX, &span).await?;
                let landing = seek.settle(pair.tray.rows(), pair.left.extent());
                (pair.tray.rows().len() == 2 || pair.left.extent() == Extent::Exhausted)
                    .then_some((pair, landing))
                    .ok_or_else(|| Fault::violated("an unlimited read finds both keys"))?
            }
            landing => (first, landing),
        };
        let (located, bytes) = match landing {
            Landing::At(index) => {
                let key = Bytes::copy_from_slice(found.tray.rows()[index].key());
                let bytes = key.len() as i64;
                (Located { key, offset: 0 }, bytes)
            }
            Landing::Beyond { offset, from } => (Located { key: from, offset }, 0),
            Landing::ReadAgain => Err(Fault::violated("two reads settle a selector"))?,
        };
        if let Sampling::AtLeast(least) = self.visit.tuning().sampling {
            self.visit.sample_read(&selector.key, bytes.max(least));
        }
        Ok(located)
    }

    pub async fn locate_unless_exact(&self, selector: &KeySelector) -> Result<Located, Fault> {
        match selector.is_exact() {
            true => Ok(Located {
                key: selector.key.clone(),
                offset: 0,
            }),
            false => self.locate(selector).await,
        }
    }

    fn first_bytes(&self, seek: &Seek) -> i32 {
        let tuning = self.visit.tuning();
        match seek.room() {
            Room::Unlimited => i32::MAX,
            Room::Limited
                if self.visit.may_shrink_search()
                    && self.visit.host().misbehaves(SHORT_SEARCH, Odds::Usual) =>
            {
                tuning.least_search_bytes
            }
            Room::Limited => tuning.search_bytes,
        }
    }

    async fn read(
        &self,
        seek: &Seek,
        bytes: i32,
        parent: &V::Span,
    ) -> Result<Gathered<V::Tray>, Fault> {
        let rows = seek.rows() as i32;
        let section = Section {
            version: self.version,
            range: seek.range().clone(),
            limits: Limits {
                rows: match seek.order() {
                    Order::Ascending => rows,
                    Order::Descending => -rows,
                },
                bytes,
            },
            hidden_prefix: 0,
        };
        gather(self.visit, &section, Some(parent)).await
    }
}

pub async fn in_turn<T>(
    first: impl Future<Output = Result<T, Fault>>,
    second: impl Future<Output = Result<T, Fault>>,
) -> Result<[T; 2], Fault> {
    let mut first = pin!(first);
    let mut second = pin!(maybe_done(second));
    let earlier = poll_fn(|context| {
        let earlier = first.as_mut().poll(context);
        let _: Poll<()> = second.as_mut().poll(context);
        earlier
    })
    .await?;
    second.as_mut().await;
    let later = second
        .take_output()
        .unwrap_or_else(|| Err(Fault::violated("a finished read has an outcome")))?;
    Ok([earlier, later])
}
