use std::{ops::ControlFlow, ptr::NonNull};

use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_worker::errands::{Desk, serve_desk};

use crate::flow::{Outcome, RawCompletion, RawOperation, finished};

#[repr(C)]
pub struct RawDesk {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_chore_drop(desk: *mut RawDesk);
    fn crustacean_chore_listen(desk: *mut RawDesk, call: usize) -> *mut RawOperation;
    fn crustacean_chore_answer(desk: *mut RawDesk, call: usize) -> Outcome;
}

struct FlowDesk(NonNull<RawDesk>);

impl Drop for FlowDesk {
    fn drop(&mut self) {
        unsafe { crustacean_chore_drop(self.0.as_ptr()) };
    }
}

impl Desk for FlowDesk {
    fn listen(&self, call: usize) -> Operation<()> {
        finished(unsafe { crustacean_chore_listen(self.0.as_ptr(), call) })
    }

    fn answer(&self, call: usize) -> Result<ControlFlow<()>, Fault> {
        let goes_on = unsafe { crustacean_chore_answer(self.0.as_ptr(), call) }.result()?;
        Ok(match goes_on {
            0 => ControlFlow::Break(()),
            _ => ControlFlow::Continue(()),
        })
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_chore_hold(
    desk: NonNull<RawDesk>,
    completion: RawCompletion,
    calls: usize,
) -> u64 {
    completion.run::<()>(serve_desk(FlowDesk(desk), calls))
}
