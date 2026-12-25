use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_core::version::Version;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Operation, Site},
    promise::Promised,
};

use crate::{
    DB_BEGIN, DB_END,
    actor::Actor,
    batch::{Batch, Outcome, Subtree},
    link::{Link, PageId},
    mutations::{MutationBuffer, Mutations},
    node::LEAF_HEIGHT,
    pager::{Caching, Observation, Pager, Purpose, Root},
    record::{Record, Records},
    search::Search,
    shelf::{Rebuild, Shelf, Span},
    sweep::{Haste, Sweep},
};

const LARGEST_ROOT_LINK: usize = 750;
const PAGES_OF_AN_EMPTY_TREE_HEIGHT: u8 = 0;
const SMALL_ROOT_LINK: Site = Site {
    component: "redwood_tree",
    number: 1,
};

struct Changes {
    mutations: Mutations,
    count: usize,
    retain_from: Version,
}

struct Core<H, P: Pager> {
    shelf: Rc<Shelf<H, P>>,
    root: RefCell<Root>,
    buffer: RefCell<MutationBuffer>,
    retain_from: Cell<Version>,
    haste: Rc<Cell<Haste>>,
    sweep: RefCell<Option<Rc<Actor<i64>>>>,
    latest: RefCell<Option<Rc<Actor<()>>>>,
}

pub struct BTree<H, P: Pager> {
    core: Rc<Core<H, P>>,
    opening: Rc<Actor<()>>,
}

impl<H: Host, P: Pager> BTree<H, P> {
    pub fn open(shelf: Shelf<H, P>) -> Self {
        let core = Rc::new(Core {
            shelf: Rc::new(shelf),
            root: RefCell::new(Root {
                height: LEAF_HEIGHT,
                link: Link::single(PageId::NONE),
            }),
            buffer: RefCell::default(),
            retain_from: Cell::new(Version(0)),
            haste: Rc::new(Cell::new(Haste::Thorough)),
            sweep: RefCell::default(),
            latest: RefCell::default(),
        });
        let opening = Rc::new(Actor::start(core.clone().open()));
        core.latest.replace(Some(opening.clone()));
        Self { core, opening }
    }

    pub fn opened(&self) -> Promised<()> {
        self.opening.promised()
    }

    pub fn set(&self, key: &[u8], value: &[u8]) {
        self.core.buffer.borrow_mut().set(key, value);
    }

    pub fn clear_key(&self, key: &[u8]) {
        self.core.buffer.borrow_mut().clear_key(key);
    }

    pub fn clear(&self, begin: &[u8], end: &[u8]) {
        self.core.buffer.borrow_mut().clear(begin..end);
    }

    pub fn retain_from(&self, version: Version) {
        self.core.retain_from.set(version);
    }

    pub fn committed(&self) -> Version {
        self.core.shelf.pager.committed()
    }

    pub fn commit(&self, version: Version) -> Promised<()> {
        self.core.commit(version)
    }

    pub fn search(
        &self,
        version: Version,
        purpose: Purpose,
        leaves: Caching,
    ) -> Result<Search<H, P>, Fault> {
        let height = self.core.root.borrow().height;
        let snapshot = self.core.shelf.pager.snapshot(version)?;
        Ok(Search::new(
            self.core.shelf.clone(),
            snapshot,
            purpose,
            leaves,
            height,
        ))
    }

    pub fn clear_and_audit(&self) -> Operation<()> {
        Box::pin(self.core.clone().clear_and_audit())
    }
}

impl<H, P: Pager> Drop for BTree<H, P> {
    fn drop(&mut self) {
        self.core.latest.take();
        self.core.sweep.take();
    }
}

impl<H: Host, P: Pager> Core<H, P> {
    async fn open(self: Rc<Self>) -> Result<(), Fault> {
        let pager = &self.shelf.pager;
        pager.recover().await?;
        self.retain_from.set(pager.oldest());
        self.shelf.forget_after(pager.committed());
        match pager.restore()? {
            Some(root) => {
                self.root.replace(root);
            }
            None => {
                let root = pager.allocate().await?;
                let link = Link::single(root);
                self.root.replace(Root {
                    height: LEAF_HEIGHT,
                    link: link.clone(),
                });
                let draft = self.shelf.empty_leaf().await?;
                pager.write(
                    Purpose::Metadata,
                    PAGES_OF_AN_EMPTY_TREE_HEIGHT,
                    &link,
                    PageId::NONE,
                    draft,
                )?;
                let backlog = pager.allocate().await?;
                pager.start_backlog(backlog)?;
            }
        }
        pager.opened();
        Ok(())
    }

    async fn clear_and_audit(self: Rc<Self>) -> Result<(), Fault> {
        self.buffer.borrow_mut().clear(DB_BEGIN..DB_END);
        self.commit(self.next_version()).await?;
        self.commit(self.next_version()).await?;
        while !self.has_swept_everything() {
            self.commit(self.next_version()).await?;
        }
        let root = self.root.borrow().clone();
        assert!(
            root.height == LEAF_HEIGHT && root.link.only().is_some(),
            "a cleared tree is one small leaf"
        );
        self.shelf.pager.audit().await
    }

    fn next_version(&self) -> Version {
        Version(self.shelf.pager.committed().0 + 1)
    }

    fn has_swept_everything(&self) -> bool {
        self.sweep
            .borrow()
            .as_ref()
            .is_none_or(|sweep| sweep.outcome() == Some(Ok(0)))
    }

    fn commit(self: &Rc<Self>, version: Version) -> Promised<()> {
        let previous = self.latest.borrow().clone();
        let buffer = self.buffer.take();
        let changes = Changes {
            count: buffer.count(),
            mutations: buffer.into_sorted(),
            retain_from: self.retain_from.get(),
        };
        let commit = Rc::new(Actor::start(self.clone().write(version, changes, previous)));
        let promised = commit.promised();
        drop(self.latest.replace(Some(commit)));
        promised
    }

    async fn write(
        self: Rc<Self>,
        version: Version,
        changes: Changes,
        previous: Option<Rc<Actor<()>>>,
    ) -> Result<(), Fault> {
        if let Some(previous) = &previous {
            previous.promised().await?;
        }
        match version == self.shelf.pager.committed() {
            true => {
                assert_eq!(changes.count, 0, "a repeated version changes nothing");
                Ok(())
            }
            false => self.write_changes(version, changes).await,
        }
    }

    async fn write_changes(
        self: Rc<Self>,
        version: Version,
        changes: Changes,
    ) -> Result<(), Fault> {
        let pager = &self.shelf.pager;
        let committed = pager.committed();
        pager.retain_from(changes.retain_from)?;
        let batch = Rc::new(Batch {
            shelf: self.shelf.clone(),
            snapshot: pager.snapshot(committed)?,
            mutations: changes.mutations,
            version,
        });
        let old = self.root.borrow().clone();
        let everything = Span::everything();
        let affected = batch
            .mutations
            .affecting(&everything.lower, &everything.upper);
        let revision = batch.start(Rc::new(Subtree {
            link: old.link.clone(),
            holder: None,
            parent: PageId::NONE,
            height: old.height,
            changes: affected,
            span: everything.clone(),
            decoding: everything,
        }));
        let outcome = revision.promised().await?;
        let link = match outcome {
            Outcome::Unchanged | Outcome::Rewritten => old.link,
            Outcome::Moved(link) => {
                let links = Records::from_iter([Record::new(DB_BEGIN, &link.to_value())]);
                self.grow(version, Rc::new(links)).await?
            }
            Outcome::Rebuilt(links) => self.grow(version, links).await?,
            Outcome::Cleared => self.plant().await?,
        };
        self.root.borrow_mut().link = link;
        self.haste.set(Haste::Brief);
        let sweep = self.sweep.borrow().clone();
        if let Some(sweep) = sweep {
            sweep.promised().await?;
        }
        pager.flush().await?;
        let root = self.root.borrow().clone();
        pager.commit(version, &root).await?;
        pager.observe(Observation::Committed);
        let sweep = Rc::new(self.start_sweep());
        drop(self.sweep.replace(Some(sweep)));
        Ok(())
    }

    fn start_sweep(&self) -> Actor<i64> {
        let shelf = self.shelf.clone();
        Actor::start_reported(self.sweep(), move |swept| {
            if let Some(fault) = swept
                .as_ref()
                .err()
                .filter(|fault| fault.code != Fault::CANCELLED.code)
            {
                shelf.pager.fail(*fault);
            }
        })
    }

    fn sweep(&self) -> impl Future<Output = Result<i64, Fault>> + use<H, P> {
        let (shelf, haste) = (self.shelf.clone(), self.haste.clone());
        async move { Sweep::new(shelf, haste)?.run().await }
    }

    async fn plant(&self) -> Result<Link, Fault> {
        let pager = &self.shelf.pager;
        let link = Link::single(pager.allocate().await?);
        self.root.borrow_mut().height = LEAF_HEIGHT;
        let draft = self.shelf.empty_leaf().await?;
        pager.write(Purpose::Commit, LEAF_HEIGHT, &link, PageId::NONE, draft)?;
        Ok(link)
    }

    async fn grow(&self, version: Version, mut links: Rc<Records>) -> Result<Link, Fault> {
        while self.needs_new_root(&links) {
            let height = {
                let mut root = self.root.borrow_mut();
                root.height += 1;
                root.height
            };
            let rebuild = Rebuild {
                span: Span::everything(),
                height,
                version,
                previous: None,
                parent: PageId::NONE,
            };
            links = Rc::new(self.shelf.write(&links, &rebuild).await?);
        }
        Ok(root_link(&links))
    }

    fn needs_new_root(&self, links: &Records) -> bool {
        links.len() > 1
            || self.is_too_long(root_link(links).blocks())
            || links.get(0).key != DB_BEGIN
    }

    fn is_too_long(&self, blocks: usize) -> bool {
        match self.shelf.host.misbehaves(SMALL_ROOT_LINK, Odds::Usual) {
            true => blocks > 1,
            false => blocks > LARGEST_ROOT_LINK,
        }
    }
}

fn root_link(links: &Records) -> Link {
    links
        .get(0)
        .value
        .and_then(Link::from_value)
        .expect("a new root has a link")
}
