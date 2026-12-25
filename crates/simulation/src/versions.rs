use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_core::treap::Treap;
use crustacean_exported::exported;

use crate::memory::{Items, Span};

#[repr(transparent)]
#[derive(Clone, Copy)]
pub struct Kind(u8);

#[derive(Clone)]
pub struct Change {
    kind: Kind,
    item: Bytes,
    inserted: i64,
}

type Changes = Treap<Change, ()>;

pub struct Versions(BTreeMap<i64, Changes>);

impl Versions {
    fn at(&self, version: i64) -> Changes {
        self.0
            .range(..=version)
            .next_back()
            .map(|(_, changes)| changes.clone())
            .expect("the version is still retained")
    }

    fn update(&mut self, change: impl FnOnce(Changes) -> Changes) {
        if let Some(mut latest) = self.0.last_entry() {
            let changes = latest.get_mut();
            *changes = change(std::mem::take(changes));
        }
    }
}

#[repr(C)]
pub struct ChangeView {
    key: Items<u8>,
    item: Items<u8>,
    inserted: i64,
    kind: Kind,
}

#[exported]
pub extern "C-unwind" fn crustacean_versions_create() -> *mut Versions {
    Box::into_raw(Box::new(Versions([(0, Changes::default())].into())))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_versions_destroy(versions: *mut Versions) {
    drop(unsafe { Box::from_raw(versions) });
}

#[exported]
pub extern "C-unwind" fn crustacean_versions_advance(versions: &mut Versions, version: i64) {
    let latest = versions.at(i64::MAX);
    versions.0.insert(version, latest);
}

#[exported]
pub extern "C-unwind" fn crustacean_versions_forget(versions: &mut Versions, oldest: i64) {
    let retained = versions.at(oldest);
    versions.0 = versions.0.split_off(&oldest);
    versions.0.insert(oldest, retained);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_versions_insert(
    versions: &mut Versions,
    change: ChangeView,
) {
    let key = unsafe { change.key.to_bytes() };
    let entry = Change {
        kind: change.kind,
        item: unsafe { change.item.to_bytes() },
        inserted: change.inserted,
    };
    versions.update(|latest| latest.insert(key, entry));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_versions_erase(versions: &mut Versions, span: Span) {
    let range = unsafe { span.to_range() };
    versions.update(|latest| latest.without(&range));
}

#[exported]
pub extern "C-unwind" fn crustacean_view_create(versions: &Versions, version: i64) -> *mut Changes {
    Box::into_raw(Box::new(versions.at(version)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_view_destroy(view: *mut Changes) {
    drop(unsafe { Box::from_raw(view) });
}

#[exported]
pub extern "C-unwind" fn crustacean_view_count(view: &Changes) -> usize {
    view.len()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_view_rank(view: &Changes, key: Items<u8>) -> usize {
    view.rank(unsafe { key.as_slice() })
}

#[exported]
pub extern "C-unwind" fn crustacean_view_at(view: &Changes, index: usize) -> ChangeView {
    let entry = view.nth(index).expect("the iterator points at a change");
    ChangeView {
        key: Items::from(entry.key.as_ref()),
        item: Items::from(entry.value.item.as_ref()),
        inserted: entry.value.inserted,
        kind: entry.value.kind,
    }
}
