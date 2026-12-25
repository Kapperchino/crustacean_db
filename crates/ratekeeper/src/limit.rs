use std::collections::BTreeMap;

use crate::tag::Tag;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum Urgency {
    Batch,
    Default,
    Immediate,
}

impl Urgency {
    pub const ALL: [Self; 3] = [Self::Batch, Self::Default, Self::Immediate];

    pub fn name(self) -> &'static str {
        match self {
            Self::Batch => "Batch",
            Self::Default => "Default",
            Self::Immediate => "Immediate",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
#[repr(C)]
pub struct TagLimit {
    pub rate: f64,
    pub expiration: f64,
}

#[derive(Clone, Debug)]
pub struct ClientLimits {
    pub tag: Tag,
    pub limits: BTreeMap<Urgency, TagLimit>,
}
