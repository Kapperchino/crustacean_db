use std::{cell::RefCell, rc::Rc};

use crustacean_core::version::Version;
use crustacean_runtime::promise::{Promise, Promised};

use super::letters::Letter;

pub struct Injected {
    pub version: Version,
    pub letters: Vec<Letter>,
}

pub type Injection = Rc<RefCell<Vec<Injected>>>;

#[derive(Default)]
pub struct Turns(RefCell<Vec<Promise<Injection>>>);

impl Turns {
    pub fn next(&self) -> Promised<Injection> {
        let turn = Promise::default();
        let promised = turn.promised();
        self.0.borrow_mut().push(turn);
        promised
    }

    pub fn give(&self, injection: &Injection) {
        let mut turn = self.0.borrow_mut().pop();
        while let Some(given) = turn {
            given.settle(Ok(injection.clone()));
            turn = self.0.borrow_mut().pop();
        }
    }
}
