use std::{cell::RefCell, rc::Rc};

use crustacean_runtime::call::{Answer, Arrival, Call};
use futures::channel::mpsc::UnboundedSender;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply<T> {
    Sent(T),
    Withheld,
}

pub struct Mailbox<T>(Rc<RefCell<Vec<Reply<T>>>>);

impl<T> Clone for Mailbox<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> Default for Mailbox<T> {
    fn default() -> Self {
        Self(Rc::default())
    }
}

impl<T: Clone> Mailbox<T> {
    pub fn replies(&self) -> Vec<Reply<T>> {
        self.0.borrow().clone()
    }
}

impl<T: 'static> Answer<T> for Mailbox<T> {
    fn send(self, reply: T) {
        self.0.borrow_mut().push(Reply::Sent(reply));
    }

    fn withhold(self) {
        self.0.borrow_mut().push(Reply::Withheld);
    }
}

pub fn post<Q, A: Clone>(inbox: &UnboundedSender<Arrival<Q, A>>, question: Q, answer: &A) {
    let answer = answer.clone();
    inbox
        .unbounded_send(Ok(Call { question, answer }))
        .unwrap_or_else(|_| panic!("the server is listening"));
}
