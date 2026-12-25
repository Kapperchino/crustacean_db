use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_runtime::{host::Host, priority::Priority};
use crustacean_storage_server::{
    history::{Entry, Release, Shape},
    window::{Change, Recent, Sighting, Window},
};

use crate::{
    flow::RawCompletion,
    host::FlowHost,
    memory::{Items, Span},
};

const RELEASED_BETWEEN_YIELDS: usize = 100;

unsafe extern "C-unwind" {
    safe fn crustacean_draw() -> u32;
}

fn draw() -> u32 {
    crustacean_draw()
}

#[repr(C)]
pub struct RawSighting {
    value: Items<u8>,
    kind: u32,
}

impl From<Sighting> for RawSighting {
    fn from(sighting: Sighting) -> Self {
        let (value, kind) = match &sighting {
            Sighting::Unseen => (Items::NONE, 0),
            Sighting::Cleared => (Items::NONE, 1),
            Sighting::Value(value) => (Items::from(value.as_ref()), 2),
        };
        Self { value, kind }
    }
}

#[repr(C)]
pub struct RawEntry {
    key: Items<u8>,
    cleared_to: Items<u8>,
    inserted: i64,
    kind: u32,
}

impl From<Option<Entry<Recent>>> for RawEntry {
    fn from(entry: Option<Entry<Recent>>) -> Self {
        entry.map_or(
            Self {
                key: Items::NONE,
                cleared_to: Items::NONE,
                inserted: 0,
                kind: 0,
            },
            |entry| {
                let Recent {
                    change,
                    inserted: Version(inserted),
                } = entry.value();
                let (cleared_to, kind) = match change {
                    Change::Set(_) => (Items::NONE, 1),
                    Change::ClearTo(end) => (Items::from(end.as_ref()), 2),
                };
                Self {
                    key: Items::from(entry.key().as_ref()),
                    cleared_to,
                    inserted: *inserted,
                    kind,
                }
            },
        )
    }
}

#[repr(C)]
pub struct RawShape {
    entries: usize,
    height: usize,
    ordered: u32,
}

#[exported]
pub extern "C-unwind" fn crustacean_window_open() -> *mut Window {
    Box::into_raw(Box::new(Window::new(draw)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_window_close(window: *mut Window) {
    drop(unsafe { Box::from_raw(window) });
}

#[exported]
pub extern "C-unwind" fn crustacean_window_advance(window: &mut Window, version: i64) {
    window.advance(Version(version));
}

#[exported]
pub extern "C-unwind" fn crustacean_window_rewind(window: &mut Window, oldest: i64) {
    drop(window.forget_before(Version(oldest)));
}

#[exported]
pub extern "C-unwind" fn crustacean_window_forget(
    window: &mut Window,
    oldest: i64,
    priority: i32,
    completion: RawCompletion,
) -> u64 {
    let mut discarded = window.forget_before(Version(oldest));
    let host = FlowHost { id: [0, 0] };
    let pinned = discarded.pin();
    let task = completion.run(async move {
        while discarded.release(RELEASED_BETWEEN_YIELDS) == Release::Partial {
            if let Some(turn) = host.give_way(Priority(priority)) {
                turn.await?;
            }
        }
        Ok(())
    });
    drop(pinned);
    task
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_window_find(
    window: &Window,
    version: i64,
    key: Items<u8>,
) -> RawSighting {
    window
        .find(Version(version), unsafe { key.as_slice() })
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_window_overhang(
    window: &Window,
    end: Items<u8>,
) -> Items<u8> {
    window
        .overhang(unsafe { end.as_slice() })
        .as_deref()
        .map_or(Items::NONE, Items::from)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_window_exclude(window: &mut Window, span: Span) {
    window.exclude(&unsafe { span.to_range() });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_window_first_from(
    window: &Window,
    key: Items<u8>,
) -> RawEntry {
    window.first_from(unsafe { key.as_slice() }).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_window_first_after(
    window: &Window,
    key: Items<u8>,
) -> RawEntry {
    window.first_after(unsafe { key.as_slice() }).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_window_last_before(
    window: &Window,
    key: Items<u8>,
) -> RawEntry {
    window.last_before(unsafe { key.as_slice() }).into()
}

#[exported]
pub extern "C-unwind" fn crustacean_window_shape(window: &Window) -> RawShape {
    window.shape().map_or(
        RawShape {
            entries: 0,
            height: 0,
            ordered: 0,
        },
        |Shape { entries, height }| RawShape {
            entries,
            height,
            ordered: 1,
        },
    )
}
