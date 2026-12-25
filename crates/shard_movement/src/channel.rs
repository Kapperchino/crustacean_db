use std::{
    cell::RefCell,
    collections::VecDeque,
    task::{Context, Poll, Waker},
};

pub struct Channel<T> {
    items: RefCell<VecDeque<T>>,
    listener: RefCell<Option<Waker>>,
}

impl<T> Default for Channel<T> {
    fn default() -> Self {
        Self {
            items: RefCell::default(),
            listener: RefCell::default(),
        }
    }
}

impl<T> Channel<T> {
    pub fn send(&self, item: T) {
        self.items.borrow_mut().push_back(item);
        let listener = self.listener.take();
        listener.into_iter().for_each(Waker::wake);
    }

    pub fn poll_next(&self, context: &mut Context<'_>) -> Poll<T> {
        let next = self.items.borrow_mut().pop_front();
        next.map_or_else(
            || {
                self.listener.replace(Some(context.waker().clone()));
                Poll::Pending
            },
            Poll::Ready,
        )
    }
}
