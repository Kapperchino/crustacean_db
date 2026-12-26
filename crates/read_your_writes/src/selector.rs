use bytes::Bytes;
use crustacean_core::{
    key::successor,
    selector::{Anchor, KeySelector},
};
use crustacean_runtime::fault::Fault;

use crate::{
    known::Known,
    view::{Kind, View},
    written::END_OF_KEYS,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyLimits {
    pub ordinary: usize,
    pub system: usize,
    pub last: Bytes,
}

impl KeyLimits {
    pub fn shortened(&self, key: Bytes) -> Bytes {
        let longest = match key.first() {
            Some(0xff) => self.system,
            _ => self.ordinary,
        };
        key.slice(..key.len().min(longest + 1))
    }

    pub fn exactly(&self, key: Bytes) -> KeySelector {
        KeySelector::first_at_or_after(self.shortened(key))
    }

    fn normalized(&self, selector: KeySelector) -> KeySelector {
        let key = match selector.anchor {
            Anchor::BeforeKey => selector.key,
            Anchor::AfterKey if selector.key == END_OF_KEYS => selector.key,
            Anchor::AfterKey => self.shortened(successor(&selector.key)),
        };
        KeySelector {
            key,
            anchor: Anchor::BeforeKey,
            ..selector
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Extremes {
    pub begin: bool,
    pub end: bool,
}

impl Extremes {
    pub fn or(self, other: Self) -> Self {
        Self {
            begin: self.begin || other.begin,
            end: self.end || other.end,
        }
    }
}

#[derive(Clone)]
pub struct Bound {
    pub selector: KeySelector,
    pub view: View,
    pub nominal: i32,
}

impl Bound {
    pub fn new(selector: KeySelector, view: View) -> Self {
        Self {
            nominal: selector.offset,
            selector,
            view,
        }
    }

    pub fn resolve(&mut self, known: &Known, limits: &KeyLimits) -> Result<Extremes, Fault> {
        let KeySelector {
            key, mut offset, ..
        } = limits.normalized(self.selector.clone());
        let was_exact = offset == 1;
        let last = &limits.last;
        let view = &mut self.view;
        view.seek(known, &key)?;
        let starts_here = view.begin()? == key;
        if offset <= 0 && starts_here && !key.is_empty() {
            view.retreat()?;
        }
        let mut reached = None;
        while offset > 1 && view.is_settled()? && view.end() < *last {
            offset -= i32::from(view.kind()? == Kind::Value);
            view.advance()?;
            reached = Some(view.begin()?);
        }
        while offset < 1 && view.is_settled()? && !view.begin()?.is_empty() {
            offset += i32::from(view.kind()? == Kind::Value);
            reached = match offset {
                1 => Some(view.begin()?),
                _ => {
                    view.retreat()?;
                    Some(view.end())
                }
            };
        }
        if !was_exact {
            self.nominal = offset;
        }
        let is_settled = view.is_settled()?;
        let extremes = Extremes {
            begin: is_settled && offset < 1,
            end: is_settled && offset > 1,
        };
        let resolved = match extremes {
            Extremes { begin: true, .. } => KeySelector::first_at_or_after(Bytes::new()),
            Extremes { end: true, .. } => limits.exactly(last.clone()),
            Extremes {
                begin: false,
                end: false,
            } => {
                while view.readable()? == Some(Kind::Empty) && view.end() < *last {
                    view.advance()?;
                    reached = Some(view.begin()?);
                }
                KeySelector {
                    key: reached.map_or(key, |edge| limits.shortened(edge.key())),
                    anchor: Anchor::BeforeKey,
                    offset,
                }
            }
        };
        self.selector = resolved;
        Ok(extremes)
    }
}
