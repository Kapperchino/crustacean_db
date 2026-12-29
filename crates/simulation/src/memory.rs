use std::{ffi::c_void, ops::Range};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, interval::Interval, key::KeyRange};
use crustacean_runtime::fault::Fault;

pub fn flagged<T>(flag: i32, set: T, clear: T) -> T {
    match flag {
        0 => clear,
        _ => set,
    }
}

pub fn amount(count: i32) -> usize {
    usize::try_from(count).unwrap_or(0)
}

pub fn completed(code: i32) -> Result<(), Fault> {
    settled(code).map_err(Fault::genuine)
}

#[repr(C)]
pub struct RawAnswer {
    code: i32,
    affirmative: i32,
}

impl RawAnswer {
    pub fn decide<T>(self, affirmed: T, denied: T) -> Result<T, Fault> {
        completed(self.code).map(|()| flagged(self.affirmative, affirmed, denied))
    }
}

#[repr(C)]
pub struct Items<T> {
    first: *const T,
    count: usize,
}

impl<T> Items<T> {
    pub fn as_ptr(&self) -> *const T {
        self.first
    }

    pub const NONE: Self = Self {
        first: std::ptr::null(),
        count: 0,
    };

    pub unsafe fn as_slice(&self) -> &[T] {
        unsafe { self.detached() }
    }

    pub unsafe fn detached<'a>(&self) -> &'a [T] {
        match self.count {
            0 => &[],
            count => unsafe { std::slice::from_raw_parts(self.first, count) },
        }
    }
}

impl<T: Copy> Items<T> {
    pub unsafe fn to_vec(&self) -> Vec<T> {
        unsafe { self.unaligned() }.collect()
    }

    pub unsafe fn unaligned(&self) -> impl Iterator<Item = T> + '_ {
        (0..self.count).map(|index| unsafe { self.first.add(index).read_unaligned() })
    }
}

impl Items<u8> {
    pub unsafe fn unpacked<T>(&self) -> impl Iterator<Item = T> + use<T> {
        let first = self.first.cast::<T>();
        (0..self.count / size_of::<T>()).map(move |at| unsafe { first.add(at).read_unaligned() })
    }

    pub unsafe fn as_label(&self) -> Option<&[u8]> {
        (!self.first.is_null()).then(|| unsafe { self.as_slice() })
    }

    pub unsafe fn to_bytes(&self) -> Bytes {
        Bytes::copy_from_slice(unsafe { self.as_slice() })
    }
}

pub struct Copied(pub Bytes);

impl From<Items<u8>> for Copied {
    fn from(items: Items<u8>) -> Self {
        Self(unsafe { items.to_bytes() })
    }
}

pub fn written(write: impl FnOnce(Collector<Items<u8>>)) -> String {
    collected::<Items<u8>, Copied>(write)
        .iter()
        .map(|part| String::from_utf8_lossy(&part.0))
        .collect()
}

impl From<Option<&[u8]>> for Items<u8> {
    fn from(label: Option<&[u8]>) -> Self {
        label.map_or(
            Self {
                first: std::ptr::null(),
                count: 0,
            },
            Self::from,
        )
    }
}

impl Items<Items<u8>> {
    pub unsafe fn to_keys(&self) -> Vec<Bytes> {
        unsafe { self.as_slice() }
            .iter()
            .map(|key| unsafe { key.to_bytes() })
            .collect()
    }
}

impl Items<Span> {
    pub unsafe fn intervals(&self) -> Vec<Interval<'_>> {
        unsafe { self.as_slice() }
            .iter()
            .map(|span| unsafe { span.as_interval() })
            .collect()
    }
}

impl<T> From<&[T]> for Items<T> {
    fn from(items: &[T]) -> Self {
        Self {
            first: items.as_ptr(),
            count: items.len(),
        }
    }
}

#[repr(C)]
pub struct Span {
    pub begin: Items<u8>,
    pub end: Items<u8>,
}

impl From<&KeyRange> for Span {
    fn from(range: &KeyRange) -> Self {
        Self {
            begin: Items::from(range.begin().as_ref()),
            end: Items::from(range.end().as_ref()),
        }
    }
}

impl From<&Range<Bytes>> for Span {
    fn from(range: &Range<Bytes>) -> Self {
        Self {
            begin: Items::from(range.start.as_ref()),
            end: Items::from(range.end.as_ref()),
        }
    }
}

impl Span {
    pub unsafe fn as_slices(&self) -> (&[u8], &[u8]) {
        unsafe { (self.begin.as_slice(), self.end.as_slice()) }
    }

    pub unsafe fn to_range(&self) -> KeyRange {
        let (begin, end) = unsafe { (self.begin.to_bytes(), self.end.to_bytes()) };
        KeyRange::new(begin, end).expect("ranges are ordered")
    }

    pub unsafe fn as_interval(&self) -> Interval<'_> {
        let (begin, end) = unsafe { (self.begin.as_slice(), self.end.as_slice()) };
        Interval::new(begin, end).expect("conflict ranges are ordered")
    }
}

impl From<Items<u8>> for Bytes {
    fn from(items: Items<u8>) -> Self {
        unsafe { items.to_bytes() }
    }
}

impl From<Span> for KeyRange {
    fn from(span: Span) -> Self {
        unsafe { span.to_range() }
    }
}

impl From<Interval<'_>> for Span {
    fn from(interval: Interval) -> Self {
        Self {
            begin: Items::from(interval.begin()),
            end: Items::from(interval.end()),
        }
    }
}

#[repr(C)]
pub struct Collector<R> {
    collected: *mut c_void,
    collect: extern "C-unwind" fn(*mut c_void, R),
}

impl<R> Collector<R> {
    pub fn new(collected: *mut c_void, collect: extern "C-unwind" fn(*mut c_void, R)) -> Self {
        Self { collected, collect }
    }

    pub fn extend(&self, items: impl IntoIterator<Item = R>) {
        items
            .into_iter()
            .for_each(|item| (self.collect)(self.collected, item));
    }
}

extern "C-unwind" fn collect<R, T: From<R>>(collected: *mut c_void, item: R) {
    unsafe { &mut *collected.cast::<Vec<T>>() }.push(T::from(item));
}

pub fn collected<R, T: From<R>>(visit: impl FnOnce(Collector<R>)) -> Vec<T> {
    let mut items: Vec<T> = Vec::new();
    visit(Collector {
        collected: (&raw mut items).cast(),
        collect: collect::<R, T>,
    });
    items
}

pub fn settled(code: i32) -> Result<(), ErrorCode> {
    match ErrorCode(code) {
        ErrorCode::SUCCESS => Ok(()),
        error => Err(error),
    }
}

pub fn decoded<R, T: From<R>>(
    decode: impl FnOnce(Collector<R>) -> i32,
) -> Result<Vec<T>, ErrorCode> {
    let mut code = ErrorCode::SUCCESS.0;
    let items = collected(|items| code = decode(items));
    settled(code).map(|()| items)
}
