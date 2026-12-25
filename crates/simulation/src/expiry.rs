use crustacean_commit_proxy::expiry::{Expiry, IdempotencyKey, Notice, Verdict};
use crustacean_core::version::Version;
use crustacean_exported::exported;

#[repr(C)]
pub struct RawIdempotencyKey {
    version: i64,
    batch: u8,
}

impl From<RawIdempotencyKey> for IdempotencyKey {
    fn from(key: RawIdempotencyKey) -> Self {
        Self {
            version: Version(key.version),
            batch: key.batch,
        }
    }
}

const KEEP: i32 = 0;
const CLEAR: i32 = 1;
const MISCOUNTED: i32 = 2;

unsafe fn receive(expiry: *mut Expiry, key: RawIdempotencyKey, notice: Notice, now: f64) -> i32 {
    match unsafe { &mut *expiry }.receive(key.into(), notice, now) {
        Ok(Verdict::Keep) => KEEP,
        Ok(Verdict::Clear) => CLEAR,
        Err(_) => MISCOUNTED,
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_expiry_create() -> *mut Expiry {
    Box::into_raw(Box::default())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_expiry_destroy(expiry: *mut Expiry) {
    drop(unsafe { Box::from_raw(expiry) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_expiry_count(expiry: *const Expiry) -> usize {
    unsafe { &*expiry }.len()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_expiry_expire(
    expiry: *mut Expiry,
    key: RawIdempotencyKey,
    now: f64,
) -> i32 {
    unsafe { receive(expiry, key, Notice::Expired, now) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_expiry_expect(
    expiry: *mut Expiry,
    key: RawIdempotencyKey,
    count: u32,
    now: f64,
) -> i32 {
    unsafe { receive(expiry, key, Notice::Expected(count), now) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_expiry_purge(expiry: *mut Expiry, before: i64) {
    unsafe { &mut *expiry }.purge(before);
}
