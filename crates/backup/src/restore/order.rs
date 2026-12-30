use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::fault::Fault;

use super::{asset::Rebasing, controller::Brief};
use crate::{
    trace::Bounds,
    uid::Uid,
    wire::{Reader, Writer},
};

const FORMAT: u64 = 0x0FDB_00B0_6301_0000;
const ABSENT: u8 = 0;
const PRESENT: u8 = 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestoreOrder {
    pub index: i32,
    pub tag: Bytes,
    pub url: Bytes,
    pub proxy: Option<Bytes>,
    pub target: Version,
    pub range: KeyRange,
    pub id: Uid,
    pub added: Bytes,
    pub removed: Bytes,
    pub reply: Uid,
}

impl RestoreOrder {
    pub fn brief(&self) -> Result<Brief, Fault> {
        Ok(Brief {
            id: self.id,
            target: self.target,
            url: self.url.clone(),
            range: self.range.clone(),
            rebasing: Rebasing::new(self.added.clone(), &self.removed)?,
        })
    }

    pub fn describe(&self) -> String {
        let text = |bytes: &Bytes| String::from_utf8_lossy(bytes).into_owned();
        format!(
            "index:{} tagName:{} url:{} proxy:{} targetVersion:{} range:{} randomUid:{} \
             addPrefix:{} removePrefix:{}",
            self.index,
            text(&self.tag),
            text(&self.url),
            self.proxy.as_ref().map(text).unwrap_or_default(),
            self.target.0,
            Bounds(&self.range),
            self.id,
            text(&self.added),
            text(&self.removed),
        )
    }
}

impl From<&RestoreOrder> for Bytes {
    fn from(order: &RestoreOrder) -> Self {
        let written = Writer::starting_with(&FORMAT.to_le_bytes())
            .i32(order.index)
            .text(&order.tag)
            .text(&order.url);
        let written = match &order.proxy {
            None => written.bytes(&[ABSENT]),
            Some(proxy) => written.bytes(&[PRESENT]).text(proxy),
        };
        written
            .version(order.target)
            .range(&order.range)
            .bytes(&order.id.bytes())
            .text(&order.added)
            .text(&order.removed)
            .bytes(&order.reply.bytes())
            .finish()
    }
}

impl TryFrom<&Bytes> for RestoreOrder {
    type Error = Fault;

    fn try_from(stored: &Bytes) -> Result<Self, Fault> {
        let mut reader = Reader::versioned(stored)?;
        let index = reader.i32()?;
        let [tag, url] = [reader.text()?, reader.text()?].map(Bytes::copy_from_slice);
        let proxy = match reader.array()? {
            [ABSENT] => None,
            [_] => Some(Bytes::copy_from_slice(reader.text()?)),
        };
        let (target, range, id) = (reader.version()?, reader.range()?, Uid::read(&mut reader)?);
        let [added, removed] = [reader.text()?, reader.text()?].map(Bytes::copy_from_slice);
        Ok(Self {
            index,
            tag,
            url,
            proxy,
            target,
            range,
            id,
            added,
            removed,
            reply: Uid::read(&mut reader)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn order(proxy: Option<Bytes>) -> RestoreOrder {
        RestoreOrder {
            index: 3,
            tag: "default_3".into(),
            url: "file:///backups/one".into(),
            proxy,
            target: Version(77),
            range: KeyRange::new("a".into(), "b".into()).unwrap(),
            id: Uid([1, 2]),
            added: "new/".into(),
            removed: Bytes::new(),
            reply: Uid([3, 4]),
        }
    }

    #[test]
    fn an_order_survives_storing() {
        [None, Some("proxy:80".into())].map(|proxy| {
            let order = order(proxy);
            let stored = Bytes::from(&order);
            assert_eq!(RestoreOrder::try_from(&stored).unwrap(), order);
        });
    }

    #[test]
    fn an_order_is_stored_field_by_field() {
        let stored = Bytes::from(&order(None));
        let expected = [
            &FORMAT.to_le_bytes()[..],
            &3i32.to_le_bytes(),
            &9u32.to_le_bytes(),
            b"default_3",
            &19u32.to_le_bytes(),
            b"file:///backups/one",
            &[0],
            &77i64.to_le_bytes(),
            &1u32.to_le_bytes(),
            b"a",
            &1u32.to_le_bytes(),
            b"b",
            &1u64.to_le_bytes(),
            &2u64.to_le_bytes(),
            &4u32.to_le_bytes(),
            b"new/",
            &0u32.to_le_bytes(),
            &3u64.to_le_bytes(),
            &4u64.to_le_bytes(),
        ];
        assert_eq!(stored, expected.concat());
    }
}
