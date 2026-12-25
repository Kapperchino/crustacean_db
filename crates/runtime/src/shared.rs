use std::{future::Future, rc::Rc};

use crate::{
    fault::Fault,
    promise::{Promise, Promised},
    tasks::TaskId,
};

struct Errand(TaskId);

impl Drop for Errand {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

pub struct Shared<T> {
    promised: Promised<T>,
    errand: Rc<Errand>,
}

impl<T> Clone for Shared<T> {
    fn clone(&self) -> Self {
        Self {
            promised: self.promised.clone(),
            errand: self.errand.clone(),
        }
    }
}

impl<T> Shared<T> {
    pub fn promised(&self) -> Promised<T> {
        self.promised.clone()
    }
}

impl<T: 'static> Shared<T> {
    pub fn launch(work: impl Future<Output = Result<T, Fault>> + 'static) -> Self {
        let promise = Promise::default();
        let promised = promise.promised();
        let task = TaskId::spawn(work, move |outcome| promise.settle(outcome));
        Self {
            promised,
            errand: Rc::new(Errand(task)),
        }
    }
}
