use std::ffi::c_void;

use crustacean_cluster_controller::broadcast::{Audience, Newsroom, Press, Readership};
use crustacean_exported::exported;
use crustacean_runtime::host::Operation;
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{RawCompletion, RawOperation, finished, started},
    host::FlowHost,
};

type Act = extern "C-unwind" fn(*mut c_void);
type Begin = extern "C-unwind" fn(*mut c_void) -> *mut RawOperation;

#[repr(C)]
pub struct RawNewsroom {
    context: *mut c_void,
    id: [u64; 2],
    listen: Act,
    revision: Begin,
    subscription: Begin,
    address_everyone: Act,
    address_subscribers: Act,
    send: Begin,
    resubscribe_missed: Act,
    resubscribe_whole: Act,
    remind: Act,
    release: Act,
    gathering: f64,
}

struct FlowNewsroom {
    host: FlowHost,
    raw: RawNewsroom,
}

impl Newsroom for FlowNewsroom {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn listen(&self) {
        (self.raw.listen)(self.raw.context);
    }

    fn revision(&self) -> Operation<()> {
        finished((self.raw.revision)(self.raw.context))
    }

    fn subscription(&self) -> Operation<()> {
        finished((self.raw.subscription)(self.raw.context))
    }

    fn address(&self, audience: Audience) {
        let address = match audience {
            Audience::Everyone => self.raw.address_everyone,
            Audience::Subscribers => self.raw.address_subscribers,
        };
        address(self.raw.context);
    }

    fn send(&self) -> Operation<usize> {
        started((self.raw.send)(self.raw.context))
            .map_ok(|missed| missed as usize)
            .boxed_local()
    }

    fn resubscribe(&self, readership: Readership) {
        let resubscribe = match readership {
            Readership::Missed => self.raw.resubscribe_missed,
            Readership::Whole => self.raw.resubscribe_whole,
        };
        resubscribe(self.raw.context);
    }

    fn remind(&self) {
        (self.raw.remind)(self.raw.context);
    }
}

impl Drop for FlowNewsroom {
    fn drop(&mut self) {
        (self.raw.release)(self.raw.context);
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_run_press(raw: RawNewsroom, completion: RawCompletion) -> u64 {
    let press = Press {
        gathering: raw.gathering,
        newsroom: FlowNewsroom {
            host: FlowHost { id: raw.id },
            raw,
        },
    };
    completion.run(press.run())
}
