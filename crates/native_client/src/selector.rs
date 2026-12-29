use bytes::Bytes;
use crustacean_core::{
    key::successor,
    selector::{Anchor, KeySelector},
};
use crustacean_runtime::coded;

use crate::chart::{END, Side};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Selector {
    pub key: Bytes,
    pub past_key: bool,
    pub offset: i32,
}

coded!(Selector {
    key,
    past_key,
    offset
});

impl From<KeySelector> for Selector {
    fn from(selector: KeySelector) -> Self {
        Self {
            key: selector.key,
            past_key: selector.anchor == Anchor::AfterKey,
            offset: selector.offset,
        }
    }
}

impl From<Selector> for KeySelector {
    fn from(selector: Selector) -> Self {
        Self {
            key: selector.key,
            anchor: match selector.past_key {
                true => Anchor::AfterKey,
                false => Anchor::BeforeKey,
            },
            offset: selector.offset,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Resolution {
    Known(Bytes),
    Sought,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Pursuit {
    Found(Bytes),
    Ask(Selector),
}

impl Selector {
    pub fn first_at_or_after(key: Bytes) -> Self {
        Self {
            key,
            past_key: false,
            offset: 1,
        }
    }

    pub fn first_after(key: Bytes) -> Self {
        Self {
            key,
            past_key: true,
            offset: 1,
        }
    }

    pub fn one_earlier(&self) -> Self {
        Self {
            offset: self.offset - 1,
            ..self.clone()
        }
    }

    pub fn is_first_at_or_after(&self) -> bool {
        !self.past_key && self.offset == 1
    }

    pub fn is_last_at_or_before(&self) -> bool {
        self.past_key && self.offset == 0
    }

    pub fn side(&self) -> Side {
        match !self.past_key && self.offset <= 0 {
            true => Side::Before,
            false => Side::Containing,
        }
    }

    pub fn is_surely_above(&self, key: &Bytes) -> bool {
        self.offset >= 1
            && match self.is_first_at_or_after() {
                true => self.key > *key,
                false => self.key >= *key,
            }
    }

    pub fn is_surely_below(&self, key: &Bytes) -> bool {
        self.offset <= 0
            && match self.is_last_at_or_before() {
                true => self.key < *key,
                false => self.key <= *key,
            }
    }

    pub fn resolution(&self) -> Resolution {
        match (self.offset, self.past_key) {
            (1, false) => Resolution::Known(self.key.clone()),
            (1, true) => Resolution::Known(successor(&self.key)),
            _ => Resolution::Sought,
        }
    }

    pub fn pursuit(self) -> Pursuit {
        match (self.key == END, self.key.is_empty(), self.offset > 0) {
            (true, _, true) => Pursuit::Found(END),
            (true, _, false) => Pursuit::Ask(Self {
                past_key: false,
                ..self
            }),
            (false, true, false) => Pursuit::Found(Bytes::new()),
            _ => Pursuit::Ask(self),
        }
    }

    pub fn pursuit_after_reply(self) -> Pursuit {
        match self.is_last_at_or_before() {
            true => Pursuit::Found(self.key),
            false => self.pursuit(),
        }
    }
}
