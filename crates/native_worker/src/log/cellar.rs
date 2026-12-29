use std::rc::Rc;

use crustacean_runtime::host::Operation;
use crustacean_storage::{host::Volume, queue::DiskQueue, ring::Disposal};
use futures::{
    FutureExt,
    future::{join, select},
};

use super::engine::{Engine, failure_of};

pub struct Cellar<V: Volume, E> {
    pub engine: Rc<E>,
    pub queue: Rc<DiskQueue<V>>,
}

impl<V: Volume, E: Engine> Cellar<V, E> {
    pub fn failure(&self) -> Operation<()> {
        select(failure_of(&self.queue), self.engine.failure())
            .map(|ended| ended.factor_first().0)
            .boxed_local()
    }

    pub fn close(&self, disposal: Disposal) -> Operation<()> {
        let store = self.engine.close(disposal);
        self.queue.close(disposal);
        join(store, self.queue.stopped())
            .map(|(store, queue)| store.and(queue))
            .boxed_local()
    }

    pub fn bytes(&self) -> i64 {
        self.engine.bytes() + self.queue.stored()
    }
}
