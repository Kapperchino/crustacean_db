use bytes::Bytes;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    question::Question,
};

use crate::{generation::Generation, identity::Identity, leader::Leader, register::Register};

pub trait Coordinators: Clone + 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn fresh_identity(&self) -> Identity;
    fn count(&self) -> usize;
    fn read(&self, coordinator: usize, generation: Generation) -> Question<Register>;
    fn write(
        &self,
        coordinator: usize,
        generation: Generation,
        value: &Bytes,
    ) -> Question<Generation>;
    fn stand(
        &self,
        coordinator: usize,
        candidate: &Leader,
        known: Identity,
        previous: Identity,
    ) -> Operation<Option<Leader>>;
    fn pulse(&self, coordinator: usize, leader: &Leader, previous: Identity) -> Operation<bool>;
    fn forward(&self, coordinator: usize, connection: &Bytes) -> Operation<()>;
    fn address(&self, coordinator: usize) -> Bytes;
    fn lock_configuration(&self) -> Operation<()>;
    fn connection(&self) -> Bytes;
    fn elsewhere(&self, connection: &Bytes) -> Result<Self, Fault>;
    fn normalized(&self, connection: &Bytes) -> Result<Bytes, Fault>;
}

pub fn majority(count: usize) -> usize {
    count / 2 + 1
}
