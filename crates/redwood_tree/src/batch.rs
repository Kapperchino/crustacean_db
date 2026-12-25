use std::{future::ready, ops::Range, rc::Rc};

use crustacean_core::version::Version;
use crustacean_runtime::{fault::Fault, host::Host};
use futures::{TryStreamExt, stream::FuturesUnordered};

use crate::{
    actor::Actor,
    branch::{Branch, Slice},
    edition::{Approach, Edition, Finished},
    leaf::Leaf,
    link::{Link, PageId},
    mutations::Mutations,
    node::{Kind, Node},
    pager::{Caching, KeyRole, Observation, Pager, Purpose, Reading, Snapshot, Urgency},
    record::Records,
    shelf::{Entry, Rebuild, Shelf, Span},
};

#[derive(Clone, Debug)]
pub enum Outcome {
    Unchanged,
    Rewritten,
    Moved(Link),
    Rebuilt(Rc<Records>),
    Cleared,
}

impl Outcome {
    pub fn keeps_link(&self) -> bool {
        matches!(self, Self::Unchanged | Self::Rewritten)
    }
}

pub struct Subtree<P: Pager> {
    pub link: Link,
    pub holder: Option<Rc<Entry<P>>>,
    pub parent: PageId,
    pub height: u8,
    pub changes: Range<usize>,
    pub span: Span,
    pub decoding: Span,
}

impl<P: Pager> Subtree<P> {
    fn approach(&self, node: Node<'_>) -> Approach {
        match !node.tree().is_empty() && self.span == self.decoding {
            true => Approach::Edit,
            false => Approach::Rebuild,
        }
    }
}

pub struct Batch<H, P: Pager> {
    pub shelf: Rc<Shelf<H, P>>,
    pub snapshot: P::Snapshot,
    pub mutations: Mutations,
    pub version: Version,
}

impl<H: Host, P: Pager> Batch<H, P> {
    pub fn start(self: &Rc<Self>, subtree: Rc<Subtree<P>>) -> Actor<Outcome> {
        Actor::start(self.clone().revise(subtree))
    }

    async fn revise(self: Rc<Self>, subtree: Rc<Subtree<P>>) -> Result<Outcome, Fault> {
        let height = subtree.height;
        let reading = Reading {
            purpose: Purpose::Commit,
            height,
            urgency: Urgency(height),
            caching: Caching::Keep,
        };
        let page = self.snapshot.read(&subtree.link, reading).await?;
        let mut entry = self.entry(&subtree, page)?;
        let node = entry.node();
        match node.height() == height {
            true => Ok(()),
            false => Err(Fault::violated("a link leads one level down")),
        }?;
        let kind = node.kind();
        let role = match kind {
            Kind::Leaf => KeyRole::Record,
            Kind::Branch => KeyRole::Boundary,
        };
        let imbalance = self.shelf.settings.imbalance;
        let edition = Edition::new(entry.page.clone(), subtree.approach(node), role, imbalance);
        match kind {
            Kind::Leaf => {
                let edition = Leaf::new(&self, edition, &mut entry.cursor).merged(&subtree);
                self.conclude(&subtree, edition).await
            }
            Kind::Branch => {
                let slices = Branch::new(&self, &subtree, &entry.page).slices(&mut entry.cursor)?;
                let progress: FuturesUnordered<_> = slices.iter().map(Slice::progress).collect();
                progress.try_for_each(|_| ready(Ok(()))).await?;
                let outcomes = slices
                    .iter()
                    .map(Slice::finished)
                    .collect::<Result<Vec<_>, _>>()?;
                let revision = Branch::new(&self, &subtree, &entry.page).revised(
                    edition,
                    &mut entry.cursor,
                    &slices,
                    &outcomes,
                )?;
                self.conclude(&subtree, revision).await
            }
        }
    }

    fn entry(&self, subtree: &Subtree<P>, page: P::Page) -> Result<Entry<P>, Fault> {
        self.shelf.pager.observe(Observation::Started {
            height: subtree.height,
        });
        match &subtree.holder {
            None => Ok(Entry {
                cursor: self.shelf.root_cursor(&page)?,
                page,
            }),
            Some(holder) => {
                let mut entry = Entry {
                    cursor: self.shelf.child_cursor(&page, holder)?,
                    page,
                };
                self.shelf
                    .check(self.snapshot.version(), holder, &mut entry);
                Ok(entry)
            }
        }
    }

    async fn conclude(
        &self,
        subtree: &Subtree<P>,
        edition: Option<Edition<P>>,
    ) -> Result<Outcome, Fault> {
        let (height, version) = (subtree.height, self.version);
        match edition {
            None => Ok(Outcome::Unchanged),
            Some(edition) if edition.is_empty() => {
                self.shelf.discard(height, &subtree.link, version)?;
                Ok(Outcome::Cleared)
            }
            Some(edition) => match edition.finish(&self.shelf.pager) {
                Finished::Edited(draft) => {
                    let link = self
                        .shelf
                        .rewrite(&subtree.link, subtree.parent, draft, version)
                        .await?;
                    match link == subtree.link {
                        true => Ok(Outcome::Rewritten),
                        false => Ok(Outcome::Moved(link)),
                    }
                }
                Finished::Collected(records) => {
                    let rebuild = Rebuild {
                        span: subtree.span.clone(),
                        height,
                        version,
                        previous: Some(subtree.link.clone()),
                        parent: subtree.parent,
                    };
                    let links = self.shelf.write(&records, &rebuild).await?;
                    Ok(Outcome::Rebuilt(Rc::new(links)))
                }
            },
        }
    }
}
