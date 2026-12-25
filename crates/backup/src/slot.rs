use std::{
    cell::RefCell,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
};

use crustacean_runtime::{fault::Fault, host::Operation};

type Occupant<T> = Rc<RefCell<Option<Operation<T>>>>;

pub struct Slot<T>(Occupant<T>);

pub struct Occupied<T>(Occupant<T>);

impl<T> Default for Slot<T> {
    fn default() -> Self {
        Self(Rc::default())
    }
}

impl<T> Slot<T> {
    pub fn fill(&self, operation: Operation<T>) -> Occupied<T> {
        let replaced = self.0.replace(Some(operation));
        drop(replaced);
        Occupied(self.0.clone())
    }

    pub fn clear(&self) {
        let abandoned = self.0.take();
        drop(abandoned);
    }
}

impl<T> Future for Occupied<T> {
    type Output = Result<T, Fault>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        match self.0.borrow_mut().as_mut() {
            Some(operation) => operation.as_mut().poll(context),
            None => Poll::Pending,
        }
    }
}
