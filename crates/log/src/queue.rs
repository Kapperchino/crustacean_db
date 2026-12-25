use std::rc::Rc;

use bytes::Bytes;
use crustacean_runtime::host::Operation;
use crustacean_storage::{
    excerpt::{Extent, Verification},
    host::Volume,
    location::Location,
    queue::{DiskQueue, Recovery},
};
use futures::FutureExt;

pub trait Queue {
    fn initialize(self: Rc<Self>, recover_at: Location) -> Operation<Recovery>;
    fn next_read(&self) -> Location;
    fn read_next(self: Rc<Self>, bytes: usize) -> Operation<Vec<u8>>;
    fn next_push(&self) -> Location;
    fn append(&self, contents: &[u8]) -> Location;
    fn pop(&self, to: Location);
    fn read(self: Rc<Self>, extent: Extent) -> Operation<Bytes>;
}

impl<H: Volume> Queue for DiskQueue<H> {
    fn initialize(self: Rc<Self>, recover_at: Location) -> Operation<Recovery> {
        DiskQueue::initialize(self, recover_at).boxed_local()
    }

    fn next_read(&self) -> Location {
        DiskQueue::next_read(self)
    }

    fn read_next(self: Rc<Self>, bytes: usize) -> Operation<Vec<u8>> {
        DiskQueue::read_next(self, bytes).boxed_local()
    }

    fn next_push(&self) -> Location {
        DiskQueue::next_push(self)
    }

    fn append(&self, contents: &[u8]) -> Location {
        self.push(contents)
    }

    fn pop(&self, to: Location) {
        DiskQueue::pop(self, to);
    }

    fn read(self: Rc<Self>, extent: Extent) -> Operation<Bytes> {
        async move {
            let excerpt = DiskQueue::read(self, extent, Verification::Full).await?;
            Ok(excerpt.slices().collect::<Vec<_>>().concat().into())
        }
        .boxed_local()
    }
}
