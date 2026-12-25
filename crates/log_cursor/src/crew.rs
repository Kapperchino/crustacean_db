use std::{cell::RefCell, collections::BTreeMap, future::Future, rc::Rc};

use crustacean_runtime::{
    assertion::asserting,
    fault::Fault,
    promise::{Promise, Promised},
};

use crate::launched::Launched;

#[derive(Default)]
struct Roster {
    enlisted: u64,
    members: BTreeMap<u64, Launched<()>>,
}

impl Roster {
    fn next_number(&mut self) -> u64 {
        self.enlisted += 1;
        self.enlisted
    }

    fn dismiss(roster: &RefCell<Self>) {
        let members = std::mem::take(&mut roster.borrow_mut().members);
        drop(members);
    }

    fn discharge(roster: &RefCell<Self>, number: u64) {
        let member = roster.borrow_mut().members.remove(&number);
        drop(member);
    }
}

#[derive(Default)]
pub struct Crew {
    failure: Promise<()>,
    roster: Rc<RefCell<Roster>>,
}

impl Crew {
    pub fn enlist(&self, work: impl Future<Output = Result<(), Fault>> + 'static) {
        let number = self.roster.borrow_mut().next_number();
        let failure = self.failure.clone();
        let roster = Rc::downgrade(&self.roster);
        let member = Launched::start(async move {
            let outcome = asserting(work).await;
            if let Some(roster) = roster.upgrade() {
                match outcome {
                    Ok(()) => Roster::discharge(&roster, number),
                    Err(fault) => {
                        Roster::dismiss(&roster);
                        failure.settle(Err(fault));
                    }
                }
            }
            Ok(())
        });
        if !member.is_ready() {
            self.roster.borrow_mut().members.insert(number, member);
        }
    }

    pub fn failure(&self) -> Promised<()> {
        self.failure.promised()
    }

    pub fn size(&self) -> usize {
        self.roster.borrow().members.len()
    }
}
