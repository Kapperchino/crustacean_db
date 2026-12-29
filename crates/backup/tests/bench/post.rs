use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use crustacean_backup::restore::duty::Mailbox;
use crustacean_runtime::{host::Operation, trigger::Trigger};
use futures::FutureExt;

struct Letters<T> {
    waiting: RefCell<VecDeque<T>>,
    arrived: Trigger,
}

pub struct Postbox<T>(Rc<Letters<T>>);

impl<T> Clone for Postbox<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> Default for Postbox<T> {
    fn default() -> Self {
        Self(Rc::new(Letters {
            waiting: RefCell::default(),
            arrived: Trigger::default(),
        }))
    }
}

impl<T> Postbox<T> {
    pub fn post(&self, letter: T) {
        self.0.waiting.borrow_mut().push_back(letter);
        self.0.arrived.fire();
    }

    fn take(&self) -> Option<T> {
        self.0.waiting.borrow_mut().pop_front()
    }
}

impl<T: 'static> Mailbox for Postbox<T> {
    type Letter = T;

    fn next(&self) -> Operation<T> {
        let postbox = self.clone();
        async move {
            let mut letter = postbox.take();
            while letter.is_none() {
                postbox.0.arrived.next().await?;
                letter = postbox.take();
            }
            Ok(letter.expect("a letter has arrived"))
        }
        .boxed_local()
    }
}
