use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use crate::host::{File, Volume};
use crustacean_runtime::{fault::Fault, promise::Promised};

const PIPELINED: usize = 1;

pub struct SyncQueue<H: Volume> {
    host: H,
    file: H::File,
    outstanding: RefCell<VecDeque<Promised<()>>>,
}

impl<H: Volume> SyncQueue<H> {
    pub fn new(host: H, file: H::File) -> Rc<Self> {
        Rc::new(Self {
            host,
            file,
            outstanding: RefCell::new(VecDeque::from([Promised::settled(Ok(()))])),
        })
    }

    pub fn request(self: &Rc<Self>) -> Promised<()> {
        let queued = {
            let outstanding = self.outstanding.borrow();
            outstanding
                .back()
                .filter(|_| outstanding.len() > PIPELINED)
                .cloned()
        };
        queued.unwrap_or_else(|| self.enqueue())
    }

    fn enqueue(self: &Rc<Self>) -> Promised<()> {
        let sync = Promised::launch(&self.host, self.clone().sync_after_previous());
        self.outstanding.borrow_mut().push_back(sync.clone());
        sync
    }

    async fn sync_after_previous(self: Rc<Self>) -> Result<(), Fault> {
        let previous = self
            .outstanding
            .borrow()
            .front()
            .cloned()
            .expect("a sync is always outstanding or done");
        previous.await?;
        self.outstanding.borrow_mut().pop_front();
        let sync = self.file.sync();
        sync.await
    }
}
