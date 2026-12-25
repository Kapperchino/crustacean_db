use std::rc::Rc;

use crate::{
    host::Volume,
    location::Location,
    page::{PAGE_SIZE, Page},
    syncs::SyncQueue,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    Older,
    Newer,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Place {
    pub side: Side,
    pub page: i64,
}

impl Side {
    pub fn index(self) -> i64 {
        match self {
            Self::Older => 0,
            Self::Newer => 1,
        }
    }
}

impl Place {
    pub fn offset(self) -> i64 {
        self.page * PAGE_SIZE as i64
    }
}

pub fn first_location(page: &Page) -> Option<Location> {
    Some(page)
        .filter(|page| page.is_intact())
        .map(Page::sequence)
}

pub fn continues(first: Option<Location>, page: Option<Location>) -> bool {
    page.is_some() && page >= first
}

pub struct Half<H: Volume> {
    pub file: H::File,
    pub syncs: Rc<SyncQueue<H>>,
    pub name: String,
    pub size: i64,
    pub popped: i64,
    pub first: Option<Location>,
}

impl<H: Volume> Half<H> {
    pub fn new(host: &H, file: H::File, name: String) -> Self {
        Self {
            syncs: SyncQueue::new(host.clone(), file.clone()),
            file,
            name,
            size: 0,
            popped: 0,
            first: None,
        }
    }

    pub fn is_drained(&self) -> bool {
        self.popped == self.size
    }

    pub fn replace_file(&mut self, host: &H, file: H::File) {
        self.syncs = SyncQueue::new(host.clone(), file.clone());
        self.file = file;
    }
}

pub struct Halves<H: Volume> {
    pub newer: Half<H>,
    pub older: Half<H>,
}

impl<H: Volume> Halves<H> {
    pub fn ordered(first: Half<H>, second: Half<H>) -> Self {
        match continues(second.first, first.first) {
            true => Self {
                newer: first,
                older: second,
            },
            false => Self {
                newer: second,
                older: first,
            },
        }
    }

    pub fn side(&self, side: Side) -> &Half<H> {
        match side {
            Side::Older => &self.older,
            Side::Newer => &self.newer,
        }
    }

    pub fn side_mut(&mut self, side: Side) -> &mut Half<H> {
        match side {
            Side::Older => &mut self.older,
            Side::Newer => &mut self.newer,
        }
    }

    pub fn swap(&mut self) {
        std::mem::swap(&mut self.older, &mut self.newer);
    }

    pub fn locate(&self, location: Location) -> Option<Place> {
        [Side::Newer, Side::Older].into_iter().find_map(|side| {
            self.side(side)
                .first
                .filter(|first| *first <= location)
                .map(|first| Place {
                    side,
                    page: location.pages_since(first),
                })
        })
    }

    pub fn older_pages(&self) -> i64 {
        let start = Some(&self.older)
            .filter(|older| older.size > 0)
            .and_then(|older| older.first)
            .unwrap_or(Location::START);
        self.newer.first.map_or(0, |newer| newer.pages_since(start))
    }

    pub fn pop(&mut self, bytes: i64) {
        let from_older = bytes.min(self.older.size - self.older.popped);
        self.older.popped += from_older;
        self.newer.popped += bytes - from_older;
    }
}
