use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction};
use crustacean_core::{error::ErrorCode, key::KeyRange, tuple};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    commands::attempts::attempt,
    desk::{Desk, Verdict},
    number,
};

const TAG_QUOTAS: &[u8] = b"\xff/tagQuota/";
const STORAGE_QUOTAS: &[u8] = b"\xff/tenant/storageQuota/";
const THROTTLE_SIGNAL: &[u8] = b"\xff\x02/throttledTags/signal";
const STAMP: &[u8] = b"XXXXXXXXXX\0\0\0\0";
const LONGEST_TAG: usize = 255;
const PAGE: i64 = 4096;
const INVALID: Fault = Fault::genuine(ErrorCode::INVALID_THROTTLE_QUOTA);
const USAGE: &str = "quota [get <tag> [reserved_throughput|total_throughput|storage] | set <tag> \
                     [reserved_throughput|total_throughput|storage] <value> | clear <tag>]";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Reserved,
    Total,
    Storage,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Quota {
    reserved: i64,
    total: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Order<'a> {
    Get {
        tag: &'a [u8],
        kind: Kind,
    },
    Set {
        tag: &'a [u8],
        kind: Kind,
        value: i64,
    },
    Clear {
        tag: &'a [u8],
    },
}

impl Kind {
    fn read(word: &[u8]) -> Option<Self> {
        match word {
            b"reserved_throughput" => Some(Self::Reserved),
            b"total_throughput" => Some(Self::Total),
            b"storage" => Some(Self::Storage),
            _ => None,
        }
    }
}

impl Quota {
    fn is_valid(self) -> bool {
        (0..=self.total).contains(&self.reserved)
    }

    fn decode<D: Desk>(desk: &D, stored: &Bytes) -> Result<Self, Fault> {
        let elements = tuple::elements(stored).unwrap_or_default();
        let numbers = || elements.iter().map(|element| tuple::integer(element));
        let quota = match (elements.len(), numbers().next(), numbers().nth(1)) {
            (2, Some(Some(reserved)), Some(Some(total))) => Ok(Self { reserved, total }),
            _ => Err(INVALID),
        }?;
        match quota.is_valid() {
            true => Ok(quota),
            false => {
                desk.host().report(
                    Event::new(Severity::Alarm, c"TagQuotaValueInvalidQuotas")
                        .by(Reporter::Nobody)
                        .detail(c"ReservedQuota", quota.reserved)
                        .detail(c"TotalQuota", quota.total),
                );
                Err(INVALID)
            }
        }
    }

    fn encode(self) -> Vec<u8> {
        [self.reserved, self.total].map(tuple::of_integer).concat()
    }

    fn with(self, kind: Kind, value: i64) -> Self {
        let paged = (value.wrapping_sub(1) / PAGE + 1).wrapping_mul(PAGE);
        match kind {
            Kind::Reserved => Self {
                reserved: paged,
                ..self
            },
            Kind::Total => Self {
                total: paged,
                ..self
            },
            Kind::Storage => self,
        }
    }
}

impl<'a> Order<'a> {
    fn read(words: &'a [Bytes]) -> Option<Self> {
        let words: Vec<&[u8]> = words.iter().map(|word| &word[..]).collect();
        let order = match words[..] {
            [_, b"get", tag, kind] => Some(Self::Get {
                tag,
                kind: Kind::read(kind)?,
            }),
            [_, b"set", tag, kind, value] => Some(Self::Set {
                tag,
                kind: Kind::read(kind)?,
                value: number::leading(value)?,
            }),
            [_, b"clear", tag] => Some(Self::Clear { tag }),
            _ => None,
        };
        order.filter(|order| order.tag().len() <= LONGEST_TAG)
    }

    fn tag(&self) -> &'a [u8] {
        match self {
            Self::Get { tag, .. } | Self::Set { tag, .. } | Self::Clear { tag } => tag,
        }
    }

    fn throughput_key(&self) -> Bytes {
        [TAG_QUOTAS, self.tag()].concat().into()
    }

    fn storage_key(&self) -> Bytes {
        [STORAGE_QUOTAS, &tuple::bytes(self.tag())].concat().into()
    }
}

async fn read<D: Desk>(
    desk: &D,
    transaction: &impl Transaction,
    key: &[u8],
) -> Result<Option<Quota>, Fault> {
    let stored = transaction.get(key).await?;
    stored
        .map(|stored| Quota::decode(desk, &stored))
        .transpose()
}

async fn show<D: Desk>(desk: &D, order: &Order<'_>, kind: Kind) -> Result<(), Fault> {
    let key = order.throughput_key();
    attempt(desk, &[Privilege::ReadSystemKeys], async |transaction| {
        let throughput = read(desk, transaction, &key);
        let value = match kind {
            Kind::Storage => {
                let stored = transaction.get(&order.storage_key()).await?;
                let number = |stored: Bytes| tuple::integer(&stored).unwrap_or_default();
                stored.map(number)
            }
            Kind::Reserved => throughput.await?.map(|quota| quota.reserved),
            Kind::Total => throughput.await?.map(|quota| quota.total),
        };
        let shown = value.map_or("<empty>".to_owned(), |value| value.to_string());
        desk.tell(&(shown + "\n"));
        Ok(())
    })
    .await
}

async fn set<D: Desk>(desk: &D, order: &Order<'_>, kind: Kind, value: i64) -> Result<(), Fault> {
    attempt(desk, &[Privilege::SystemKeys], async |transaction| {
        match kind {
            Kind::Storage => transaction.set(&order.storage_key(), &tuple::of_integer(value))?,
            Kind::Reserved | Kind::Total => {
                let key = order.throughput_key();
                let quota = read(desk, transaction, &key).await?.unwrap_or_default();
                let quota = Some(quota.with(kind, value)).filter(|quota| quota.is_valid());
                transaction.set(&key, &quota.ok_or(INVALID)?.encode())?;
                transaction.stamp(THROTTLE_SIGNAL, STAMP)?;
            }
        }
        transaction.commit().await?;
        desk.tell("Successfully updated quota.\n");
        Ok(())
    })
    .await
}

async fn clear<D: Desk>(desk: &D, order: &Order<'_>) -> Result<(), Fault> {
    attempt(desk, &[Privilege::SystemKeys], async |transaction| {
        transaction.clear(&KeyRange::single(order.storage_key()))?;
        transaction.clear(&KeyRange::single(order.throughput_key()))?;
        transaction.commit().await?;
        desk.tell("Successfully cleared quota.\n");
        Ok(())
    })
    .await
}

pub async fn run<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    let order = Order::read(words);
    match &order {
        None => {
            desk.tell(USAGE);
            Ok(Verdict::Failed)
        }
        Some(order) => {
            match *order {
                Order::Get { kind, .. } => show(desk, order, kind).await?,
                Order::Set { kind, value, .. } => set(desk, order, kind, value).await?,
                Order::Clear { .. } => clear(desk, order).await?,
            }
            Ok(Verdict::Done)
        }
    }
}
