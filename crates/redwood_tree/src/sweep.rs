use std::{cell::Cell, rc::Rc};

use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};

use crate::{
    link::Link,
    node::{LEAF_HEIGHT, LOWEST_BRANCH_HEIGHT},
    pager::{Caching, Observation, Pager, Purpose, Reading, Retired, Snapshot, Urgency},
    shelf::Shelf,
    tree::Reach,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Haste {
    Thorough,
    Brief,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Queue {
    Remaining,
    Exhausted,
}

struct Doomed<T> {
    retired: Retired,
    page: Operation<T>,
}

pub struct Sweep<H, P: Pager> {
    shelf: Rc<Shelf<H, P>>,
    haste: Rc<Cell<Haste>>,
    snapshot: P::Snapshot,
}

impl<H: Host, P: Pager> Sweep<H, P> {
    pub fn new(shelf: Rc<Shelf<H, P>>, haste: Rc<Cell<Haste>>) -> Result<Self, Fault> {
        haste.set(Haste::Thorough);
        let snapshot = shelf.pager.snapshot(shelf.pager.committed())?;
        Ok(Self {
            shelf,
            haste,
            snapshot,
        })
    }

    pub async fn run(self) -> Result<i64, Fault> {
        let mut freed = 0;
        let mut queue = Queue::Remaining;
        while queue == Queue::Remaining {
            let doomed = self.next_batch().await?;
            let is_last = doomed.len() < self.shelf.settings.sweep.batch;
            for Doomed { retired, page } in doomed {
                freed += self.free(&page.await?, &retired)?;
            }
            if is_last || self.has_done_enough(freed) {
                queue = Queue::Exhausted;
            }
        }
        Ok(freed)
    }

    fn has_done_enough(&self, freed: i64) -> bool {
        let limits = self.shelf.settings.sweep;
        match self.haste.get() {
            Haste::Brief => freed >= limits.fewest_pages.min(limits.most_pages),
            Haste::Thorough => freed >= limits.most_pages,
        }
    }

    async fn next_batch(&self) -> Result<Vec<Doomed<P::Page>>, Fault> {
        let size = self.shelf.settings.sweep.batch;
        let mut doomed = Vec::with_capacity(size);
        let mut queue = Queue::Remaining;
        while queue == Queue::Remaining && doomed.len() < size {
            match self.shelf.pager.pop().await? {
                None => queue = Queue::Exhausted,
                Some(retired) => doomed.push(self.doom(retired)),
            }
        }
        Ok(doomed)
    }

    fn doom(&self, retired: Retired) -> Doomed<P::Page> {
        let reading = Reading {
            purpose: Purpose::LazyClear,
            height: retired.height,
            urgency: Urgency::LEAF,
            caching: Caching::Bypass,
        };
        Doomed {
            page: self.snapshot.read(&retired.link, reading),
            retired,
        }
    }

    fn free(&self, page: &P::Page, retired: &Retired) -> Result<i64, Fault> {
        let node = self.shelf.whole_node(page, Reach::UNKNOWN)?;
        let is_expected = node.height() == retired.height && retired.height > LEAF_HEIGHT;
        match (is_expected, node.tree().is_empty()) {
            (true, false) => Ok(()),
            (false, _) => Err(Fault::violated("only branches are cleared lazily")),
            (true, true) => Err(Fault::violated("a retired branch has records")),
        }?;
        let children = node
            .tree()
            .live_values()
            .into_iter()
            .filter_map(Link::from_value)
            .try_fold(0, |freed, link| {
                self.free_child(link, retired).map(|pages| freed + pages)
            })?;
        let own = self.discard(retired.height, &retired.link, retired)?;
        Ok((children + own) as i64)
    }

    fn free_child(&self, link: Link, retired: &Retired) -> Result<usize, Fault> {
        match retired.height {
            LOWEST_BRANCH_HEIGHT => self.discard(LEAF_HEIGHT, &link, retired),
            height => {
                self.shelf.pager.push_front(&Retired {
                    height: height - 1,
                    version: retired.version,
                    link: link.clone(),
                })?;
                self.shelf.pager.observe(Observation::Requeued {
                    height,
                    pages: link.blocks(),
                });
                Ok(0)
            }
        }
    }

    fn discard(&self, height: u8, link: &Link, retired: &Retired) -> Result<usize, Fault> {
        self.shelf.discard(height, link, retired.version)?;
        self.shelf.pager.observe(Observation::Freed {
            height: retired.height,
            pages: link.blocks(),
        });
        Ok(link.blocks())
    }
}
