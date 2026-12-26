pub mod ballot;
pub mod canvass;
pub mod draft;
pub mod nodes;
pub mod quorum;
pub mod relocation;
pub mod single;

use std::rc::Rc;

use bytes::Bytes;
use crustacean_coordination::identity::Identity;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{fault::Fault, host::Operation};

const CLASSES: [&[u8]; 2] = [b"\xff\xff/configClasses/", b"\xff\xff/configClasses0"];
const GLOBAL_KNOBS: [&[u8]; 2] = [b"\xff\xff/globalKnobs", b"\xff\xff/globalKnobs\0"];
const KNOBS: &[u8] = b"\xff\xff/knobs/";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Catalogue {
    Classes,
    GlobalKnobs,
    KnobsOf(Bytes),
}

impl Catalogue {
    pub fn listed_in(begin: &Bytes, end: &Bytes) -> Result<Self, Fault> {
        let range = [begin.as_ref(), end.as_ref()];
        let is_single = end.strip_suffix(b"\0") == Some(begin.as_ref());
        match (range, begin.strip_prefix(KNOBS)) {
            (CLASSES, _) => Ok(Self::Classes),
            (GLOBAL_KNOBS, _) => Ok(Self::GlobalKnobs),
            (_, Some(class)) if is_single => Ok(Self::KnobsOf(begin.slice_ref(class))),
            _ => Err(Fault::genuine(ErrorCode::INVALID_CONFIG_DB_RANGE_READ)),
        }
    }
}

pub trait ConfigTransaction {
    fn read_version(self: Rc<Self>) -> Operation<Version>;
    fn cached_read_version(&self) -> Option<Version>;
    fn value(self: Rc<Self>, name: Bytes) -> Operation<Option<Bytes>>;
    fn names(self: Rc<Self>, begin: Bytes, end: Bytes) -> Operation<Vec<Bytes>>;
    fn set(&self, name: &Bytes, value: &Bytes) -> Result<(), Fault>;
    fn clear(&self, name: &Bytes) -> Result<(), Fault>;
    fn commit(self: Rc<Self>) -> Operation<()>;
    fn committed_version(&self) -> Option<Version>;
    fn size(&self) -> i64;
    fn recover(self: Rc<Self>, fault: Fault) -> Operation<()>;
    fn reset(&self);
    fn start_over(&self);
    fn identify(&self, identity: Identity);
}
