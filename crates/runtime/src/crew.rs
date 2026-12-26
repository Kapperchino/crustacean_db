use std::{cell::RefCell, future::Future, rc::Rc};

use crate::{
    fault::Fault,
    promise::{Promise, Promised},
    tasks::TaskId,
};

#[derive(Default)]
pub struct Crew {
    members: Rc<RefCell<Vec<TaskId>>>,
    failed: Promise<()>,
}

impl Crew {
    pub fn add(&self, work: impl Future<Output = Result<(), Fault>> + 'static) {
        let failed = self.failed.clone();
        self.enlist(TaskId::spawn(work, move |finished| {
            if let Some(fault) = setback(finished) {
                failed.settle(Err(fault));
            }
        }));
    }

    pub fn rely_on(&self, work: impl Future<Output = Result<(), Fault>> + 'static) {
        let (members, failed) = (self.members.clone(), self.failed.clone());
        self.enlist(TaskId::spawn(work, move |finished| {
            if let Some(fault) = setback(finished) {
                disband(&members);
                failed.settle(Err(fault));
            }
        }));
    }

    pub fn launch<T: 'static>(
        &self,
        work: impl Future<Output = Result<T, Fault>> + 'static,
    ) -> Promised<T> {
        let promise = Promise::default();
        let promised = promise.promised();
        self.enlist(TaskId::spawn(work, move |outcome| promise.settle(outcome)));
        promised
    }

    pub fn failure(&self) -> Promised<()> {
        self.failed.promised()
    }

    pub fn hand_over(&self, successor: &Self) {
        let mut leaving = self.members.take();
        successor.members.borrow_mut().append(&mut leaving);
    }

    pub fn dismiss(&self) {
        disband(&self.members);
    }

    fn enlist(&self, task: TaskId) {
        if task.is_unfinished() {
            let mut members = self.members.borrow_mut();
            members.retain(|member| member.is_unfinished());
            members.push(task);
        }
    }
}

fn setback(finished: Result<(), Fault>) -> Option<Fault> {
    finished.err().filter(|fault| *fault != Fault::CANCELLED)
}

fn disband(members: &RefCell<Vec<TaskId>>) {
    let leaving = members.take();
    leaving.into_iter().for_each(TaskId::cancel);
}

impl Drop for Crew {
    fn drop(&mut self) {
        self.dismiss();
    }
}
