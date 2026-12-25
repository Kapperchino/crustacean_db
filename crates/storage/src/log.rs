use std::rc::Rc;

use crustacean_runtime::{host::Operation, promise::Promised};

use crate::location::Location;

pub trait Log {
    fn read_next(self: Rc<Self>, bytes: usize) -> Operation<Vec<u8>>;
    fn next_read(&self) -> Location;
    fn push(&self, contents: &[u8]) -> Location;
    fn pop(&self, to: Location);
    fn commit(self: Rc<Self>) -> Promised<()>;
    fn commit_overhead(&self) -> usize;
}
