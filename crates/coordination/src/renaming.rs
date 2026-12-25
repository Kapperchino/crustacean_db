use std::rc::Rc;

use bytes::Bytes;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    forwarding::ADDRESSES,
    movable::Movable,
    register::Register,
    store::{Row, Store},
};

const EVERYTHING: std::ops::Range<Bytes> = Bytes::new()..Bytes::from_static(b"\xff\xff");

pub struct Renaming {
    pub old: Bytes,
    pub new: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    Keep,
    Move(Bytes),
    Rewrite(Bytes),
}

impl Renaming {
    pub fn change(&self, row: &Row, host: &impl Host) -> Result<Change, Fault> {
        match (row.key == self.old, ADDRESSES.stripped(&row.key)) {
            (true, _) => Ok(Change::Move(self.new.clone())),
            (false, Some(key)) if key == self.old => Ok(Change::Move(ADDRESSES.with(&self.new))),
            (false, Some(_)) => Ok(self.renamed(&row.value)),
            (false, None) => self.rewritten(&row.value, host),
        }
    }

    fn renamed(&self, connection: &Bytes) -> Change {
        connection
            .strip_prefix(self.old.as_ref())
            .map_or(Change::Keep, |rest| {
                Change::Rewrite([&self.new, rest].concat().into())
            })
    }

    fn rewritten(&self, contents: &Bytes, host: &impl Host) -> Result<Change, Fault> {
        let register = Register::stored(Some(contents.clone()), host)?;
        let renamed = register
            .value
            .clone()
            .map(|value| Movable::opened(value, host))
            .transpose()?
            .and_then(|movable| {
                let connection = movable.other.clone()?;
                let renamed = movable.renamed(&self.old, &self.new)?;
                host.report(
                    Event::new(Severity::Debug, c"UpdateCCSInMovableValue")
                        .detail(c"OldConnectionString", &connection),
                );
                Some(Register {
                    value: Some(renamed.document()),
                    ..register
                })
            });
        Ok(renamed.map_or(Change::Keep, |register| {
            Change::Rewrite(register.document())
        }))
    }

    pub async fn apply(self, host: impl Host, store: Rc<impl Store>) -> Result<(), Fault> {
        let rows = store.scan(EVERYTHING).await?;
        rows.iter()
            .try_for_each(|row| match self.change(row, &host)? {
                Change::Keep => Ok(()),
                Change::Move(key) => store
                    .clear(&row.key)
                    .and_then(|()| store.set(&key, &row.value)),
                Change::Rewrite(value) => store.set(&row.key, &value),
            })?;
        store.commit().await
    }
}
