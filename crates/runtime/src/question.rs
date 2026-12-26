use std::any::Any;

use crate::host::Operation;

pub type Request = Box<dyn Any>;

pub struct Question<T> {
    pub answer: Operation<T>,
    pub request: Request,
}

impl<T> From<Operation<T>> for Question<T> {
    fn from(answer: Operation<T>) -> Self {
        Self {
            answer,
            request: Box::new(()),
        }
    }
}
