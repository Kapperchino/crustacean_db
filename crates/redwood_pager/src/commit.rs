use std::rc::Rc;

use bytes::Bytes;
use crustacean_runtime::fault::Fault;

use crate::{
    disk::Storage,
    ids::{PageId, Version},
    pager::{Durability, Pace, Pager},
    platform::Platform,
};

const DRAINING_COMMITS: usize = 2;

pub struct Commit<F: Platform> {
    pub pager: Rc<Pager<F>>,
    pub version: Version,
    pub record: Bytes,
}

impl<F: Platform> Commit<F> {
    pub async fn run(self) -> Result<(), Fault> {
        let pager = &self.pager;
        let backup = pager.committed(|header| header.page.clone());
        drop(pager.write_header(PageId::BACKUP_HEADER, backup));
        pager.pace.set(Pace::Hurried);
        pager.cleaning().await?;
        pager.clone().flush_queues().await?;
        let queues = pager.queues().states();
        pager.change(|header| {
            header.committed = self.version;
            header.queues = queues;
        });
        pager.finish_writes().await?;
        if let (Storage::File, Durability::Established) =
            (pager.disk.storage(), pager.durability.get())
        {
            pager.disk.sync().await?;
        }
        pager.change(|header| header.record = self.record.clone());
        pager.encode_header();
        let primary = pager.pending(|header| header.page.clone());
        pager.write_header(PageId::PRIMARY_HEADER, primary).await?;
        if let Storage::File = pager.disk.storage() {
            pager.disk.sync().await?;
            pager.durability.set(Durability::Established);
        }
        pager.settle_header();
        pager.expire(pager.oldest());
        pager.start_cleanup();
        pager.pages.flush_prioritized();
        Ok(())
    }
}

pub struct Drain<F: Platform>(pub Rc<Pager<F>>);

impl<F: Platform> Drain<F> {
    pub async fn run(self) -> Result<(), Fault> {
        let pager = &self.0;
        pager.committing().await?;
        let window = pager.window.replace(0);
        let mut committed = 0;
        while committed < DRAINING_COMMITS {
            let version = pager.last_committed();
            pager.set_oldest(version)?;
            pager.commit(version.next(), pager.commit_record()).await?;
            committed += 1;
        }
        match pager.queues().remaps.counts().records {
            0 => {
                pager.window.set(window);
                pager.platform.drained()
            }
            _ => Err(Fault::violated("two commits drain the remap queue")),
        }
    }
}
