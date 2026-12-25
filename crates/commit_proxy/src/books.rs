use std::{cell::RefCell, collections::HashSet};

use crate::{pops::PopHistory, restoration::Restoration, whitelist::Whitelist};

pub struct Books {
    pub whitelist: Whitelist,
    pub pops: RefCell<PopHistory>,
    pub over_quota: RefCell<HashSet<i64>>,
    pub restoration: Restoration,
}

impl Books {
    pub fn new(whitelist: Whitelist) -> Self {
        Self {
            whitelist,
            pops: RefCell::default(),
            over_quota: RefCell::default(),
            restoration: Restoration::default(),
        }
    }
}
