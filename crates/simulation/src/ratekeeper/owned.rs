pub struct Owned<T> {
    raw: *mut T,
    drop: unsafe extern "C-unwind" fn(*mut T),
}

impl<T> Owned<T> {
    pub fn new(raw: *mut T, drop: unsafe extern "C-unwind" fn(*mut T)) -> Self {
        Self { raw, drop }
    }

    pub fn raw(&self) -> *mut T {
        self.raw
    }
}

impl<T> Drop for Owned<T> {
    fn drop(&mut self) {
        unsafe { (self.drop)(self.raw) };
    }
}
