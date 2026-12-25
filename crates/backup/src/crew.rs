use std::{cell::RefCell, future::Future, rc::Rc};

use crustacean_runtime::{
    assertion::asserting,
    fault::Fault,
    promise::{Promise, Promised},
};

use crate::actor::Actor;

#[derive(Default)]
pub struct Crew {
    failure: Promise<()>,
    members: Rc<RefCell<Vec<Actor<()>>>>,
}

impl Crew {
    pub fn enlist(&self, work: impl Future<Output = Result<(), Fault>> + 'static) {
        let failure = self.failure.clone();
        let members = Rc::downgrade(&self.members);
        let member = Actor::launch(async move {
            if let Err(fault) = asserting(work).await {
                let others = members.upgrade().map(|members| members.take());
                drop(others);
                failure.settle(Err(fault));
            }
            Ok(())
        });
        self.members.borrow_mut().push(member);
    }

    pub fn failure(&self) -> Promised<()> {
        self.failure.promised()
    }
}
