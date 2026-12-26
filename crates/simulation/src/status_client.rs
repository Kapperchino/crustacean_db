use std::{ffi::c_void, ptr::NonNull};

use crustacean_core::error::ErrorCode;
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_status::client_report::{
    Coordinator, Currency, DataHealth, Health, Reachability, StatusDesk, StatusSubscription,
    Survey, Tolerance, expire_subscription, fetch_status,
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Delivery, Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::{Collector, Items, collected, flagged},
};

#[repr(C)]
pub struct RawDesk {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawSubscription {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawCoordinator {
    address: Items<u8>,
    is_reachable: i32,
    has_protocol: i32,
    protocol: u64,
}

impl From<RawCoordinator> for Coordinator {
    fn from(raw: RawCoordinator) -> Self {
        Self {
            address: text(&raw.address),
            reachability: reachability(raw.is_reachable),
            protocol: (raw.has_protocol != 0).then_some(raw.protocol),
        }
    }
}

#[repr(C)]
struct RawTolerance {
    is_some: i32,
    data: i32,
    availability: i32,
}

#[repr(C)]
struct RawAnswer {
    is_some: i32,
    value: i64,
}

impl RawAnswer {
    fn known(self) -> Option<i64> {
        (self.is_some != 0).then_some(self.value)
    }
}

unsafe extern "C-unwind" {
    fn crustacean_status_desk_drop(desk: *mut RawDesk);
    fn crustacean_status_desk_survey(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_status_desk_has_quorum(desk: *mut RawDesk) -> i32;
    fn crustacean_status_desk_coordinators(
        desk: *mut RawDesk,
        found: Collector<RawCoordinator>,
    ) -> Outcome;
    fn crustacean_status_desk_location(desk: *mut RawDesk) -> Items<u8>;
    fn crustacean_status_desk_connection(desk: *mut RawDesk) -> Items<u8>;
    fn crustacean_status_desk_check_file(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_status_desk_read_connection(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_status_desk_last_text(desk: *mut RawDesk) -> Items<u8>;
    fn crustacean_status_desk_leader(desk: *mut RawDesk) -> Items<u8>;
    fn crustacean_status_desk_leader_changed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_status_desk_ask_leader(desk: *mut RawDesk);
    fn crustacean_status_desk_replied(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_status_desk_tolerance(desk: *mut RawDesk, known: &mut RawTolerance) -> Outcome;
    fn crustacean_status_desk_set_tolerance(desk: *mut RawDesk, tolerance: RawTolerance);
    fn crustacean_status_desk_recovery(desk: *mut RawDesk) -> Items<u8>;
    fn crustacean_status_desk_database(desk: *mut RawDesk) -> RawAnswer;
    fn crustacean_status_desk_process_messages(desk: *mut RawDesk) -> RawAnswer;
    fn crustacean_status_desk_data(desk: *mut RawDesk) -> RawAnswer;
    fn crustacean_status_desk_messages(desk: *mut RawDesk) -> RawAnswer;
    fn crustacean_status_desk_keep_cluster(desk: *mut RawDesk);
    fn crustacean_status_desk_finish(desk: *mut RawDesk, client: Items<u8>) -> *mut c_void;
    fn crustacean_status_subscription_drop(subscription: *mut RawSubscription);
    fn crustacean_status_subscription_longest_idle(subscription: *mut RawSubscription) -> f64;
    fn crustacean_status_subscription_last_used(subscription: *mut RawSubscription) -> f64;
    fn crustacean_status_subscription_cancel(subscription: *mut RawSubscription);
}

fn text(items: &Items<u8>) -> String {
    String::from_utf8_lossy(unsafe { items.as_slice() }).into_owned()
}

fn reachability(is_reachable: i32) -> Reachability {
    flagged(
        is_reachable,
        Reachability::Reachable,
        Reachability::Unreachable,
    )
}

const HOST: FlowHost = FlowHost { id: [0; 2] };

struct FlowDesk(NonNull<RawDesk>);

impl FlowDesk {
    fn raw(&self) -> *mut RawDesk {
        self.0.as_ptr()
    }
}

impl Drop for FlowDesk {
    fn drop(&mut self) {
        unsafe { crustacean_status_desk_drop(self.raw()) };
    }
}

impl StatusDesk for FlowDesk {
    type Host = FlowHost;
    type Document = Document;

    fn host(&self) -> &FlowHost {
        &HOST
    }
    fn survey(&self) -> Operation<()> {
        finished(unsafe { crustacean_status_desk_survey(self.raw()) })
    }
    fn surveyed(&self) -> Result<Survey, Fault> {
        let quorum = reachability(unsafe { crustacean_status_desk_has_quorum(self.raw()) });
        let mut outcome = Outcome::NONE;
        let coordinators = collected(|found| {
            outcome = unsafe { crustacean_status_desk_coordinators(self.raw(), found) };
        });
        outcome.finished().map(|()| Survey {
            quorum,
            coordinators,
        })
    }
    fn location(&self) -> String {
        text(&unsafe { crustacean_status_desk_location(self.raw()) })
    }
    fn check_file(&self) -> Operation<Currency> {
        started(unsafe { crustacean_status_desk_check_file(self.raw()) })
            .map_ok(|is_current| match is_current {
                0 => Currency::Outdated,
                _ => Currency::Current,
            })
            .boxed_local()
    }
    fn stored_connection(&self) -> Operation<String> {
        let desk = self.raw();
        finished(unsafe { crustacean_status_desk_read_connection(desk) })
            .map_ok(move |()| text(&unsafe { crustacean_status_desk_last_text(desk) }))
            .boxed_local()
    }
    fn connection(&self) -> String {
        text(&unsafe { crustacean_status_desk_connection(self.raw()) })
    }
    fn leader(&self) -> Option<String> {
        let leader = text(&unsafe { crustacean_status_desk_leader(self.raw()) });
        (!leader.is_empty()).then_some(leader)
    }
    fn leader_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_status_desk_leader_changed(self.raw()) })
    }
    fn ask_leader(&self) {
        unsafe { crustacean_status_desk_ask_leader(self.raw()) };
    }
    fn replied(&self) -> Operation<Result<(), ErrorCode>> {
        started(unsafe { crustacean_status_desk_replied(self.raw()) })
            .map_ok(|code| match code {
                0 => Ok(()),
                code => Err(ErrorCode(code as i32)),
            })
            .boxed_local()
    }
    fn tolerance(&self) -> Result<Option<Tolerance>, Fault> {
        let mut known = RawTolerance {
            is_some: 0,
            data: 0,
            availability: 0,
        };
        unsafe { crustacean_status_desk_tolerance(self.raw(), &mut known) }.finished()?;
        Ok((known.is_some != 0).then_some(Tolerance {
            data: known.data,
            availability: known.availability,
        }))
    }
    fn set_tolerance(&self, tolerance: Tolerance) {
        let tolerance = RawTolerance {
            is_some: 1,
            data: tolerance.data,
            availability: tolerance.availability,
        };
        unsafe { crustacean_status_desk_set_tolerance(self.raw(), tolerance) };
    }
    fn health(&self) -> Health {
        let desk = self.raw();
        let recovery = unsafe { crustacean_status_desk_recovery(desk).to_bytes() };
        Health {
            recovery: (!recovery.is_empty()).then_some(recovery),
            database: unsafe { crustacean_status_desk_database(desk) }
                .known()
                .map(|is_available| is_available != 0),
            process_messages: unsafe { crustacean_status_desk_process_messages(desk) }
                .known()
                .map(|messages| messages as usize),
            data: unsafe { crustacean_status_desk_data(desk) }
                .known()
                .map(|health| match health {
                    0 => DataHealth::Unknown,
                    1 => DataHealth::Healthy,
                    _ => DataHealth::Unhealthy,
                }),
            messages: unsafe { crustacean_status_desk_messages(desk) }
                .known()
                .map(|messages| messages as usize),
        }
    }
    fn keep_cluster(&self) {
        unsafe { crustacean_status_desk_keep_cluster(self.raw()) };
    }
    fn finish(&self, client: &[u8]) -> Document {
        let client = Items::from(client);
        Document(unsafe { crustacean_status_desk_finish(self.raw(), client) as u64 })
    }
}

pub struct Document(u64);

impl Delivery for Document {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        self.0
    }
}

struct FlowSubscription(NonNull<RawSubscription>);

impl FlowSubscription {
    fn raw(&self) -> *mut RawSubscription {
        self.0.as_ptr()
    }
}

impl Drop for FlowSubscription {
    fn drop(&mut self) {
        unsafe { crustacean_status_subscription_drop(self.raw()) };
    }
}

impl StatusSubscription for FlowSubscription {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &HOST
    }
    fn longest_idle(&self) -> f64 {
        unsafe { crustacean_status_subscription_longest_idle(self.raw()) }
    }
    fn last_used(&self) -> f64 {
        unsafe { crustacean_status_subscription_last_used(self.raw()) }
    }
    fn cancel(&self) {
        unsafe { crustacean_status_subscription_cancel(self.raw()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_client_fetch(
    desk: NonNull<RawDesk>,
    completion: RawCompletion,
) -> u64 {
    completion.run(fetch_status(FlowDesk(desk)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_client_expire(
    subscription: NonNull<RawSubscription>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(expire_subscription(FlowSubscription(subscription)))
}
