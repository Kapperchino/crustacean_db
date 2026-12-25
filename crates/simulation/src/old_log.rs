use std::rc::Rc;

use crustacean_core::{tag::Tag, version::Version};
use crustacean_exported::exported;
use crustacean_log::{pop::Admission, shared::Shared};
use crustacean_old_log::{pop::Pops, release::Release};

use crate::{
    flow::{Delivery, RawCompletion},
    log::{Era, Log, LogOptions, RawTag, text},
    memory::Items,
    queue::shared,
};

impl Delivery for Admission {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        self as u64
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_old_log_open(
    release: Release,
    options: LogOptions,
) -> *const Log {
    Rc::into_raw(Rc::new(Shared {
        edition: release.edition(),
        ..unsafe { options.open() }
    }))
}

#[exported]
pub extern "C-unwind" fn crustacean_old_log_remove(log: &Log, era: &Era) -> usize {
    log.registry.remove(era.settings.id);
    log.registry.count()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_old_log_holds_pops(
    log: &Log,
    owner: Items<u8>,
) -> Admission {
    match log.pop_gate.owner() == unsafe { text(owner) } {
        true => Admission::Granted,
        false => Admission::Refused,
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_old_generation_pop(
    era: *const Era,
    tag: RawTag,
    to: i64,
    completion: RawCompletion,
) -> u64 {
    completion.run(Pops(unsafe { shared(era) }).request(Tag::from(tag), Version(to)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_old_generation_open_pops(
    era: *const Era,
    owner: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    completion.run(Pops(unsafe { shared(era) }).open(unsafe { text(owner) }))
}
