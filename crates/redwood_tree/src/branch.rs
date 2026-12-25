use std::rc::Rc;

use crustacean_runtime::{fault::Fault, host::Host, promise::Promised};

use crate::{
    actor::Actor,
    batch::{Batch, Outcome, Subtree},
    cursor::{Cursor, Seek},
    edition::{Contents, Edition},
    link::Link,
    mutations::Coverage,
    node::{LOWEST_BRANCH_HEIGHT, Node},
    pager::{Observation, Page, Pager, Retired},
    record::{Record, Records},
    shelf::{Entry, Key, Siblings, Span},
    tree::Tree,
};

const CROWD: u32 = 2;

enum Progress {
    Known(Outcome),
    Running(Actor<Outcome>),
}

pub struct Slice<P: Pager> {
    begin: Rc<Entry<P>>,
    end: Cursor,
    subtree: Rc<Subtree<P>>,
    expected_upper: Option<Key>,
    progress: Progress,
}

impl<P: Pager> Slice<P> {
    pub fn progress(&self) -> Promised<Outcome> {
        match &self.progress {
            Progress::Known(outcome) => Promised::settled(Ok(outcome.clone())),
            Progress::Running(actor) => actor.promised(),
        }
    }

    pub fn finished(&self) -> Result<Outcome, Fault> {
        self.progress()
            .outcome()
            .expect("every slice was waited for")
    }

    fn first_boundary<'a>(&'a self, outcome: &'a Outcome) -> Option<&'a [u8]> {
        match outcome {
            Outcome::Cleared => None,
            Outcome::Rebuilt(links) => Some(links.get(0).key),
            Outcome::Unchanged | Outcome::Rewritten | Outcome::Moved(_) => {
                Some(&self.subtree.decoding.lower)
            }
        }
    }

    fn expected_upper(&self, outcome: &Outcome) -> Option<&Key> {
        match outcome {
            Outcome::Cleared => None,
            Outcome::Unchanged | Outcome::Rewritten => self.expected_upper.as_ref(),
            Outcome::Moved(_) => Some(&self.subtree.decoding.upper),
            Outcome::Rebuilt(links) => links
                .get(links.len() - 1)
                .value
                .map(|_| &self.subtree.span.upper),
        }
    }
}

struct Ceiling {
    decoding: Key,
    expected: Option<Key>,
}

impl Ceiling {
    fn firm(key: Key) -> Self {
        Self {
            decoding: key.clone(),
            expected: Some(key),
        }
    }
}

struct Extent {
    upper: Key,
    ceiling: Ceiling,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Passed {
    Nothing,
    Siblings,
}

enum Sibling {
    Linked(Key),
    Unlinked(Key),
}

impl Sibling {
    fn at(cursor: &Cursor, tree: Tree<'_>) -> Option<Self> {
        cursor.item(tree).map(|item| {
            let record = item.record();
            match record.value {
                Some(_) => Self::Linked(record.key.into()),
                None => Self::Unlinked(record.key.into()),
            }
        })
    }

    fn key(self) -> Key {
        match self {
            Self::Linked(key) | Self::Unlinked(key) => key,
        }
    }
}

pub struct Branch<'a, H, P: Pager> {
    batch: &'a Rc<Batch<H, P>>,
    subtree: &'a Subtree<P>,
    page: &'a P::Page,
}

impl<'a, H: Host, P: Pager> Branch<'a, H, P> {
    pub fn new(batch: &'a Rc<Batch<H, P>>, subtree: &'a Subtree<P>, page: &'a P::Page) -> Self {
        Self {
            batch,
            subtree,
            page,
        }
    }

    fn tree(&self) -> Tree<'a> {
        Node::new(self.page.bytes()).tree()
    }

    pub fn slices(&self, cursor: &mut Cursor) -> Result<Vec<Slice<P>>, Fault> {
        let mut slices = Vec::new();
        let mut lower = self.subtree.span.lower.clone();
        cursor.first(self.tree());
        while cursor.is_valid() {
            let slice = self.slice(cursor, lower)?;
            lower = slice.subtree.span.upper.clone();
            slices.push(slice);
        }
        Ok(slices)
    }

    fn slice(&self, cursor: &mut Cursor, lower: Key) -> Result<Slice<P>, Fault> {
        let tree = self.tree();
        let mutations = &self.batch.mutations;
        let (link, first) = {
            let item = cursor.item(tree).expect("the cursor is at a link");
            let record = item.record();
            let link = record
                .value
                .and_then(Link::from_value)
                .expect("a slice begins at a linked child");
            (link, Key::from(record.key))
        };
        let begin = Rc::new(Entry {
            page: self.page.clone(),
            cursor: cursor.clone(),
        });
        let ceiling = self.ceiling_above(cursor);
        let nearest = Extent {
            upper: self.upper_at(cursor),
            ceiling,
        };
        let changes = mutations.affecting(&lower, &nearest.upper);
        let coverage = mutations.coverage(&changes, &lower);
        let limit = &*mutations.at(changes.end).key;
        let Extent { upper, ceiling } =
            match (coverage, cursor.is_valid(), *limit == *nearest.upper) {
                (Coverage::Unchanged | Coverage::Cleared, true, false) => {
                    self.extended(cursor, nearest, limit)
                }
                _ => nearest,
            };
        let subtree = Rc::new(Subtree {
            link,
            holder: Some(begin.clone()),
            parent: self.subtree.link.first(),
            height: self.subtree.height - 1,
            changes,
            span: Span { lower, upper },
            decoding: Span {
                lower: first,
                upper: ceiling.decoding,
            },
        });
        let end = cursor.clone();
        let progress = match coverage {
            Coverage::Unchanged => Progress::Known(Outcome::Unchanged),
            Coverage::Mixed => Progress::Running(self.batch.start(subtree.clone())),
            Coverage::Cleared => {
                self.retire(&begin.cursor, &end)?;
                Progress::Known(Outcome::Cleared)
            }
        };
        Ok(Slice {
            begin,
            end,
            subtree,
            expected_upper: ceiling.expected,
            progress,
        })
    }

    fn extended(&self, cursor: &mut Cursor, nearest: Extent, limit: &[u8]) -> Extent {
        match self.pass(cursor, limit) {
            Passed::Nothing => nearest,
            Passed::Siblings => {
                let upper = self.upper_at(cursor);
                Extent {
                    ceiling: self.ceiling_below(cursor, &upper),
                    upper,
                }
            }
        }
    }

    fn pass(&self, cursor: &mut Cursor, limit: &[u8]) -> Passed {
        let start = cursor.position();
        cursor.seek_to(self.tree(), Seek::AtMost, Record::boundary(limit), 0);
        let has_moved = cursor.position() != start;
        match (has_moved, Sibling::at(cursor, self.tree())) {
            (false, _) => Passed::Nothing,
            (true, Some(Sibling::Unlinked(_))) => {
                cursor.previous(self.tree());
                Passed::Siblings
            }
            (true, _) => Passed::Siblings,
        }
    }

    fn ceiling_above(&self, cursor: &mut Cursor) -> Ceiling {
        cursor.next(self.tree());
        match Sibling::at(cursor, self.tree()) {
            None => Ceiling::firm(self.subtree.decoding.upper.clone()),
            Some(Sibling::Linked(key)) => Ceiling::firm(key),
            Some(Sibling::Unlinked(key)) => {
                cursor.next(self.tree());
                Ceiling {
                    decoding: key,
                    expected: None,
                }
            }
        }
    }

    fn ceiling_below(&self, cursor: &Cursor, upper: &Key) -> Ceiling {
        let mut last = cursor.clone();
        last.previous(self.tree());
        match Sibling::at(&last, self.tree()) {
            Some(Sibling::Unlinked(key)) => Ceiling {
                decoding: key,
                expected: None,
            },
            Some(Sibling::Linked(_)) | None => Ceiling::firm(upper.clone()),
        }
    }

    fn upper_at(&self, cursor: &Cursor) -> Key {
        Sibling::at(cursor, self.tree())
            .map_or_else(|| self.subtree.span.upper.clone(), Sibling::key)
    }

    fn retire(&self, begin: &Cursor, end: &Cursor) -> Result<(), Fault> {
        let (tree, version) = (self.tree(), self.batch.version);
        let shelf = &self.batch.shelf;
        let mut cursor = begin.clone();
        while cursor.position() != end.position() {
            let link = cursor
                .item(tree)
                .and_then(|item| item.record().value.and_then(Link::from_value));
            match (link, self.subtree.height) {
                (None, _) => Ok(()),
                (Some(link), LOWEST_BRANCH_HEIGHT) => {
                    shelf.discard(LOWEST_BRANCH_HEIGHT, &link, version)
                }
                (Some(link), height) => shelf.pager.push_back(&Retired {
                    height: height - 1,
                    version,
                    link,
                }),
            }?;
            cursor.next(tree);
        }
        Ok(())
    }

    pub fn revised(
        &self,
        mut edition: Edition<P>,
        cursor: &mut Cursor,
        slices: &[Slice<P>],
        outcomes: &[Outcome],
    ) -> Result<Option<Edition<P>>, Fault> {
        let shelf = &self.batch.shelf;
        let page = self.subtree.link.first();
        let mut siblings = shelf.siblings(page);
        let following = slices
            .iter()
            .zip(outcomes)
            .skip(1)
            .map(Some)
            .chain(std::iter::once(None));
        slices
            .iter()
            .zip(outcomes)
            .zip(following)
            .for_each(|((slice, outcome), following)| {
                let is_altered = edition.contents() == Contents::Altered || !outcome.keeps_link();
                let boundary = match (following, is_altered) {
                    (Some((slice, outcome)), _) => slice.first_boundary(outcome),
                    (None, true) => Some(&*self.subtree.span.upper),
                    (None, false) => Some(&*self.subtree.decoding.upper),
                };
                self.apply(&mut edition, &mut siblings, slice, outcome);
                self.close_gap(&mut edition, slice, outcome, boundary);
            });
        let is_crowded = siblings.count() > CROWD;
        shelf.keep_siblings(page, siblings);
        match (edition.contents(), is_crowded) {
            (Contents::Same, false) => Ok(None),
            (Contents::Altered, false) => Ok(Some(edition)),
            (Contents::Altered, true) => {
                self.redirect(&mut edition, cursor, siblings)?;
                Ok(Some(edition))
            }
            (Contents::Same, true) => {
                edition.edit_regardless();
                shelf.pager.observe(Observation::Forced {
                    height: self.subtree.height,
                });
                let redirected = self.redirect(&mut edition, cursor, siblings)?;
                Ok((redirected > 0).then_some(edition))
            }
        }
    }

    fn apply(
        &self,
        edition: &mut Edition<P>,
        siblings: &mut Siblings,
        slice: &Slice<P>,
        outcome: &Outcome,
    ) {
        let pager = &self.batch.shelf.pager;
        let (begin, end) = (&slice.begin.cursor, &slice.end);
        match outcome {
            Outcome::Unchanged => edition.keep(begin, end),
            Outcome::Rewritten => {
                let ids = slice.subtree.link.ids();
                ids.iter().for_each(|id| siblings.note(*id));
                edition.keep(begin, end);
            }
            Outcome::Moved(link) => {
                let value = link.to_value();
                let moved = Record::new(&slice.subtree.decoding.lower, &value);
                edition.replace(pager, begin, end, &Records::from_iter([moved]));
            }
            Outcome::Rebuilt(links) => edition.replace(pager, begin, end, links),
            Outcome::Cleared => edition.replace(pager, begin, end, &Records::default()),
        }
    }

    fn close_gap(
        &self,
        edition: &mut Edition<P>,
        slice: &Slice<P>,
        outcome: &Outcome,
        boundary: Option<&[u8]>,
    ) {
        let missing = slice
            .expected_upper(outcome)
            .filter(|expected| boundary != Some(&***expected));
        if let Some(expected) = missing {
            let unlinked = Records::from_iter([Record::boundary(expected)]);
            edition.insert_all(&self.batch.shelf.pager, &slice.end, &unlinked);
        }
    }

    fn redirect(
        &self,
        edition: &mut Edition<P>,
        cursor: &mut Cursor,
        siblings: Siblings,
    ) -> Result<usize, Fault> {
        let shelf = &self.batch.shelf;
        let (height, version) = (self.subtree.height, self.batch.version);
        let mut redirected = 0;
        if !edition.is_empty() {
            edition.links_mut(&shelf.pager, cursor, |value| {
                let target = Link::from_value(value)
                    .and_then(|link| link.only())
                    .filter(|id| siblings.may_include(*id))
                    .map_or(Ok(None), |id| shelf.detach(height, id, version))?;
                if let Some(target) = target {
                    value.copy_from_slice(&target.0.to_le_bytes());
                    redirected += 1;
                }
                Ok(())
            })?;
            shelf.keep_siblings(self.subtree.link.first(), Siblings::default());
        }
        Ok(redirected)
    }
}
