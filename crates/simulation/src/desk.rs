use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use crate::host::FlowHost;

pub type RawDesk = c_void;
pub type Release = unsafe extern "C-unwind" fn(*mut RawDesk);

struct Desk {
    raw: NonNull<RawDesk>,
    release: Release,
}

impl Drop for Desk {
    fn drop(&mut self) {
        unsafe { (self.release)(self.raw.as_ptr()) };
    }
}

#[derive(Clone)]
pub struct Seat {
    pub host: FlowHost,
    desk: Rc<Desk>,
}

impl Seat {
    pub fn taken(raw: *mut RawDesk, release: Release) -> Self {
        let raw = NonNull::new(raw).expect("a desk is given");
        Self {
            host: FlowHost { id: [0; 2] },
            desk: Rc::new(Desk { raw, release }),
        }
    }

    pub fn raw(&self) -> *mut RawDesk {
        self.desk.raw.as_ptr()
    }
}
