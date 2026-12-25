use std::{cell::RefCell, rc::Rc};

use crustacean_runtime::{
    eventual::Eventual,
    host::{Host, Setting},
};

use crate::{
    binding::{Binding, Reach},
    envelope,
    gate::Gate,
    ids::PageId,
    leaf::{Leaf, Link, Position},
    page::Page,
    record::Codec,
    space::Space,
};

const EARLY_PAGE_ODDS: f64 = 0.01;
const CRAMPED_PAGE_ODDS: f64 = 0.5;
const LEAST_CRAMPED_ROOM: usize = 50;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Room {
    Here,
    NewPage,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tail {
    Clean,
    Dirty,
}

struct Sheet<P> {
    id: PageId,
    leaf: Option<Leaf<P>>,
    used: usize,
    first_written: PageId,
}

impl<P> Sheet<P> {
    fn unopened(id: PageId) -> Self {
        Self {
            id,
            leaf: None,
            used: 0,
            first_written: PageId::NONE,
        }
    }
}

pub struct Writer<P> {
    pub gate: Gate,
    sheet: RefCell<Sheet<P>>,
    operations: RefCell<Eventual<()>>,
}

impl<P> Default for Writer<P> {
    fn default() -> Self {
        Self {
            gate: Gate::default(),
            sheet: RefCell::new(Sheet::unopened(PageId::NONE)),
            operations: RefCell::new(Eventual::ready(())),
        }
    }
}

impl<P: Page> Writer<P> {
    pub fn page_id(&self) -> PageId {
        self.sheet.borrow().id
    }

    pub fn first_written(&self) -> PageId {
        self.sheet.borrow().first_written
    }

    pub fn link(&self) -> Option<Link> {
        self.sheet.borrow().leaf.as_ref().map(Leaf::link)
    }

    pub fn tail(&self) -> Tail {
        match self.sheet.borrow().used {
            0 => Tail::Clean,
            _ => Tail::Dirty,
        }
    }

    pub fn room_for(&self, host: &impl Host, size: usize) -> Room {
        let (used, fits) = {
            let sheet = self.sheet.borrow();
            let fits = sheet
                .leaf
                .as_ref()
                .is_some_and(|leaf| sheet.used + size <= leaf.link().room);
            (sheet.used, fits)
        };
        let whimsical =
            used > 0 && host.setting() == Setting::Simulated && host.uniform() < EARLY_PAGE_ODDS;
        match fits && !whimsical {
            true => Room::Here,
            false => Room::NewPage,
        }
    }

    pub fn put<C: Codec>(&self, codec: &C, record: &C::Record) {
        let mut sheet = self.sheet.borrow_mut();
        let start = sheet.used;
        let end = start + codec.size(record);
        sheet
            .leaf
            .as_ref()
            .expect("a page is open for writing")
            .put(codec, record, start..end);
        sheet.used = end;
    }

    pub fn finish<S: Space<Page = P>>(&self, space: &Rc<S>, next: Position) -> Option<Link> {
        let (id, leaf) = {
            let mut sheet = self.sheet.borrow_mut();
            let id = std::mem::replace(&mut sheet.id, next.page);
            let leaf = sheet.leaf.take()?;
            sheet.used = next.offset;
            if !sheet.first_written.exists() {
                sheet.first_written = id;
            }
            (id, leaf)
        };
        let link = Link {
            next,
            ..leaf.link()
        };
        leaf.relink(&link);
        leaf.clear(link.end..link.room);
        space.clone().store(id, &leaf.0);
        Some(link)
    }

    pub fn open<S: Space<Page = P>>(
        &self,
        space: &Rc<S>,
        binding: &Binding,
        id: PageId,
        reach: Reach,
    ) {
        let page = space.blank();
        page.write(|bytes| envelope::prepare(bytes, binding.kind(), binding.queue.0 as u8));
        page.reveal();
        let leaf = Leaf(page);
        let room = cramped(space.host(), leaf.capacity());
        leaf.clear(room..leaf.capacity());
        leaf.relink(&Link {
            next: Position {
                page: PageId(0),
                offset: 0,
            },
            end: 0,
            place: binding.place(id, reach),
            room,
        });
        let mut sheet = self.sheet.borrow_mut();
        sheet.id = id;
        sheet.leaf = Some(leaf);
        sheet.used = 0;
    }

    pub fn reset(&self, id: PageId) {
        self.sheet.replace(Sheet::unopened(id));
        self.operations.replace(Eventual::ready(()));
    }

    pub fn follow(&self, writing: Eventual<()>) {
        if !writing.is_settled() {
            let earlier = self.operations.replace(Eventual::ready(()));
            self.operations.replace(earlier.and(writing));
        }
    }

    pub fn cancel(&self) {
        let operations = self.operations.borrow().clone();
        operations.cancel();
    }
}

fn cramped(host: &impl Host, room: usize) -> usize {
    let cramped = host.setting() == Setting::Simulated && host.uniform() < CRAMPED_PAGE_ODDS;
    match cramped {
        true => host.between(LEAST_CRAMPED_ROOM as i64..room as i64) as usize,
        false => room,
    }
}
