use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{
    coded,
    fault::Fault,
    host::{Host, Operation},
};

use crate::{
    client::{
        Catalogue,
        draft::{Amendment, Proposal},
    },
    generation::Generation,
    key::ConfigKey,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Setting {
    pub packed: Bytes,
    pub text: Bytes,
}

coded!(Setting { packed, text });

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Errand {
    Value,
    Classes,
    Knobs,
}

impl From<&Catalogue> for Errand {
    fn from(catalogue: &Catalogue) -> Self {
        match catalogue {
            Catalogue::Classes => Self::Classes,
            Catalogue::GlobalKnobs | Catalogue::KnobsOf(_) => Self::Knobs,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Residence {
    Current,
    Abandoned,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Patience {
    pub opening: f64,
    pub longest_pause: f64,
}

pub trait Readers: 'static {
    fn value(&self, generation: Generation, key: &ConfigKey) -> Operation<Option<Setting>>;
    fn names(&self, generation: Generation, catalogue: &Catalogue) -> Operation<Vec<Bytes>>;
}

pub trait Nodes: 'static {
    type Readers: Readers;

    fn count(&self) -> usize;
    fn residence(&self) -> Residence;
    fn open(&self, node: usize, seen: Option<Version>) -> Operation<Generation>;
    fn commit(&self, node: usize, proposal: &Proposal) -> Operation<()>;
    fn gather(&self, readers: &[usize], errand: Errand) -> Operation<Self::Readers>;
}

pub trait Node: Readers {
    fn open(&self) -> Operation<Generation>;
    fn commit(&self, proposal: &Proposal) -> Operation<()>;
}

pub trait Dictionary: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn patience(&self) -> Patience;
    fn key(&self, name: &Bytes) -> Result<ConfigKey, Fault>;
    fn setting(&self, name: &Bytes, value: &Bytes) -> Result<Amendment, Fault>;
    fn clearing(&self, name: &Bytes) -> Result<Amendment, Fault>;
}

pub trait Directory: Dictionary {
    type Nodes: Nodes;

    fn nodes(&self) -> Self::Nodes;
}
