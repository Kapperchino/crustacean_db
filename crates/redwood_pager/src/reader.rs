use std::{cell::RefCell, rc::Rc};

use crustacean_runtime::{eventual::Eventual, fault::Fault};

use crate::{
    gate::Gate,
    ids::PageId,
    leaf::{ExtentPlace, Leaf, Position},
    page::Page,
    record::Codec,
    space::Space,
    watch::unless_failed,
};

pub const RECORDS_FILL_THEIR_PAGE: &str = "queue records lie before the end of their page";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Spent {
    pub page: PageId,
    pub place: ExtentPlace,
}

#[derive(Clone, Debug)]
pub struct Taken<R> {
    pub record: R,
    pub spent: Option<Spent>,
}

pub enum Step<R, P> {
    Exhausted,
    BeyondLimit,
    Taken(Taken<R>),
    Loading(Eventual<P>),
}

enum Current<P> {
    Here(Leaf<P>),
    Loading(Eventual<P>),
}

struct Ahead<P> {
    page: PageId,
    loading: Eventual<P>,
}

struct Stand<P> {
    position: Position,
    end: PageId,
    leaf: Option<Leaf<P>>,
    ahead: Option<Ahead<P>>,
}

pub struct Reader<P> {
    pub gate: Gate,
    stand: RefCell<Stand<P>>,
}

impl<P: Page> Reader<P> {
    pub fn new(position: Position, end: PageId) -> Self {
        Self {
            gate: Gate::default(),
            stand: RefCell::new(Stand {
                position,
                end,
                leaf: None,
                ahead: None,
            }),
        }
    }

    pub fn position(&self) -> Position {
        self.stand.borrow().position
    }

    pub fn end(&self) -> PageId {
        self.stand.borrow().end
    }

    pub fn is_exhausted(&self) -> bool {
        let stand = self.stand.borrow();
        !stand.position.page.exists() || stand.position.page == stand.end
    }

    pub fn start<S: Space<Page = P>>(&self, space: &Rc<S>) {
        let position = self.position();
        if position.page != self.end() {
            self.prefetch(space, position.page);
        }
    }

    pub fn restart<S: Space<Page = P>>(&self, space: &Rc<S>) {
        self.leave_page();
        self.start(space);
    }

    pub fn enter(&self, page: P) {
        self.stand.borrow_mut().leaf = Some(Leaf(page));
    }

    pub fn rewind(&self, position: Position) {
        self.stand.borrow_mut().position = position;
        self.leave_page();
    }

    pub fn extend(&self, end: PageId) {
        self.stand.borrow_mut().end = end;
    }

    pub fn cancel(&self) {
        let loading = self
            .stand
            .borrow()
            .ahead
            .as_ref()
            .map(|ahead| ahead.loading.clone());
        loading.into_iter().for_each(|loading| loading.cancel());
    }

    pub fn step<S: Space<Page = P>, C: Codec>(
        &self,
        space: &Rc<S>,
        codec: &C,
        limit: Option<&C::Record>,
    ) -> Result<Step<C::Record, P>, Fault> {
        match self.is_exhausted() {
            true => Ok(Step::Exhausted),
            false => match self.current(space)? {
                Current::Loading(loading) => Ok(Step::Loading(loading)),
                Current::Here(leaf) => self.take(space, codec, &leaf, limit),
            },
        }
    }

    fn take<S: Space<Page = P>, C: Codec>(
        &self,
        space: &Rc<S>,
        codec: &C,
        leaf: &Leaf<P>,
        limit: Option<&C::Record>,
    ) -> Result<Step<C::Record, P>, Fault> {
        let misplaced = || Fault::violated(RECORDS_FILL_THEIR_PAGE);
        let position = self.position();
        let decoded = leaf.get(codec, position.offset).ok_or_else(misplaced)?;
        match limit.is_some_and(|limit| codec.exceeds(&decoded.record, limit)) {
            true => Ok(Step::BeyondLimit),
            false => {
                let link = leaf.link();
                let offset = link
                    .within(position.offset + decoded.size)
                    .ok_or_else(misplaced)?;
                self.stand.borrow_mut().position.offset = offset;
                let spent = (offset == link.end).then(|| {
                    self.turn_page(space, link.next);
                    Spent {
                        page: position.page,
                        place: link.place,
                    }
                });
                Ok(Step::Taken(Taken {
                    record: decoded.record,
                    spent,
                }))
            }
        }
    }

    fn turn_page<S: Space<Page = P>>(&self, space: &Rc<S>, next: Position) {
        self.stand.borrow_mut().position = next;
        if next.page != self.end() && self.page_ahead() != next.page {
            self.prefetch(space, next.page);
        }
        self.leave_page();
    }

    fn leave_page(&self) {
        let left = self.stand.borrow_mut().leaf.take();
        drop(left);
    }

    fn page_ahead(&self) -> PageId {
        self.stand
            .borrow()
            .ahead
            .as_ref()
            .map_or(PageId::NONE, |ahead| ahead.page)
    }

    fn current<S: Space<Page = P>>(&self, space: &Rc<S>) -> Result<Current<P>, Fault> {
        let leaf = self.stand.borrow().leaf.clone();
        match leaf {
            Some(leaf) => Ok(Current::Here(leaf)),
            None => self.arrive(space),
        }
    }

    fn arrive<S: Space<Page = P>>(&self, space: &Rc<S>) -> Result<Current<P>, Fault> {
        let wanted = self.position().page;
        let expected = self
            .stand
            .borrow()
            .ahead
            .as_ref()
            .filter(|ahead| ahead.page == wanted)
            .map(|ahead| ahead.loading.clone());
        let loading = expected.unwrap_or_else(|| self.prefetch(space, wanted));
        match loading.outcome() {
            None => Ok(Current::Loading(loading)),
            Some(Err(fault)) => Err(*fault),
            Some(Ok(page)) => {
                let leaf = Leaf(page.clone());
                self.enter(page.clone());
                let next = leaf.link().next.page;
                match next == self.end() {
                    true => self.forget_ahead(),
                    false => drop(self.prefetch(space, next)),
                }
                Ok(Current::Here(leaf))
            }
        }
    }

    fn forget_ahead(&self) {
        let forgotten = self.stand.borrow_mut().ahead.take();
        drop(forgotten);
    }

    fn prefetch<S: Space<Page = P>>(&self, space: &Rc<S>, page: PageId) -> Eventual<P> {
        let read = space.clone().load(page);
        let loading = match read.is_settled() {
            true => read,
            false => Eventual::launch(unless_failed(read, space.failure())),
        };
        let ahead = Ahead {
            page,
            loading: loading.clone(),
        };
        let earlier = self.stand.borrow_mut().ahead.replace(ahead);
        drop(earlier);
        loading
    }
}
