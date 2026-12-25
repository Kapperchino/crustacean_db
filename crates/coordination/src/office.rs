use bytes::Bytes;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};

use crate::{election::Contacting, identity::Identity, leader::Leader};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bulletin {
    Unwritten,
    Current(Identity),
    Redirection,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Departure {
    Changed,
    Failed(Fault),
    Cancelled,
}

pub trait Visitor: 'static {
    fn redirect(self, bulletin: Identity, connection: &Bytes);
    fn refuse(self, fault: Fault);
}

pub trait Audience: 'static {
    type Visitor: Visitor;
    type Contacts: 'static;
    type Pursuit: 'static;

    fn pursue(&self, contacts: &Self::Contacts) -> Self::Pursuit;
    fn admit(&self, visitor: &Self::Visitor);
    fn dismiss(&self, visitor: &Self::Visitor);
    fn inform(&self, visitor: Self::Visitor);
    fn bulletin(&self) -> Bulletin;
    fn next_bulletin(&self) -> Operation<()>;
    fn redirect(&self, bulletin: Identity, connection: &Bytes);
    fn leader(&self) -> Option<Leader>;
    fn next_leader(&self) -> Operation<()>;
}

pub trait Office: Clone + 'static {
    type Host: Host;
    type Audience: Audience;

    fn host(&self) -> &Self::Host;
    fn fresh_identity(&self) -> Identity;
    fn audience(&self) -> Self::Audience;
    fn connection(&self) -> Bytes;
    fn cluster_name(&self) -> Bytes;
    fn cluster_key(&self) -> Bytes;
    fn coordinators_in(&self, contacts: &Contacting<Self>) -> Bytes;
    fn normalized(&self, connection: &Bytes) -> Result<Bytes, Fault>;
    fn take_role(&self);
    fn keep_role(&self) -> Operation<()>;
    fn leave_role(&self, departure: Departure);
}
