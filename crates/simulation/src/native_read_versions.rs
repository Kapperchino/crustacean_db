use crustacean_exported::exported;
use crustacean_native_client::{
    batching::{BatchPolicy, Contact, Freshness},
    locating::{Locating, Reach, Remainder, Warming, locate, warm},
    read_version::{
        Arrival, Complaints, Consulting, Gathering, Renewing, Standing, arrive, consult, gather,
        renew,
    },
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    desk::{RawDesk, Seat},
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::flagged,
};

#[repr(C)]
pub struct RawContact {
    confirmed: f64,
    contacted: f64,
    delay: f64,
}

impl From<Contact> for RawContact {
    fn from(contact: Contact) -> Self {
        Self {
            confirmed: contact.confirmed,
            contacted: contact.contacted,
            delay: contact.delay,
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_grv_locating_drop(desk: *mut RawDesk);
    fn crustacean_grv_locating_back_off(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_grv_locating_count_request(desk: *mut RawDesk);
    fn crustacean_grv_locating_proxies_changed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_grv_locating_ask(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_grv_locating_accept(desk: *mut RawDesk) -> Outcome;
    fn crustacean_grv_locating_remember(desk: *mut RawDesk, shard: usize) -> Outcome;
    fn crustacean_grv_locating_conclude(desk: *mut RawDesk);
    fn crustacean_grv_locating_lament_overload(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_grv_warming_drop(desk: *mut RawDesk);
    fn crustacean_grv_warming_start(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_grv_warming_locate(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_grv_warming_remainder(desk: *mut RawDesk) -> i32;
    fn crustacean_grv_warming_most_ranges(desk: *mut RawDesk) -> i64;
    fn crustacean_grv_warming_advance(desk: *mut RawDesk);
    fn crustacean_grv_warming_begin_reading(desk: *mut RawDesk);
    fn crustacean_grv_warming_read_version(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_grv_warming_recover(desk: *mut RawDesk, fault: Outcome) -> *mut RawOperation;
    fn crustacean_grv_consulting_drop(desk: *mut RawDesk);
    fn crustacean_grv_consulting_begin(desk: *mut RawDesk);
    fn crustacean_grv_consulting_prepare(desk: *mut RawDesk);
    fn crustacean_grv_consulting_proxies_changed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_grv_consulting_ask(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_grv_consulting_accept(desk: *mut RawDesk) -> Outcome;
    fn crustacean_grv_consulting_complain(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_grv_gathering_drop(desk: *mut RawDesk);
    fn crustacean_grv_gathering_hear(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_grv_gathering_latency(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_grv_gathering_collected(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_grv_gathering_take(desk: *mut RawDesk) -> usize;
    fn crustacean_grv_gathering_count_full(desk: *mut RawDesk);
    fn crustacean_grv_gathering_count_expired(desk: *mut RawDesk);
    fn crustacean_grv_gathering_sample(desk: *mut RawDesk, latency: f64);
    fn crustacean_grv_gathering_dispatch(desk: *mut RawDesk);
    fn crustacean_grv_arrival_drop(desk: *mut RawDesk);
    fn crustacean_grv_arrival_reply(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_grv_arrival_note(desk: *mut RawDesk);
    fn crustacean_grv_arrival_is_locked_out(desk: *mut RawDesk) -> i32;
    fn crustacean_grv_arrival_count_completed(desk: *mut RawDesk) -> Outcome;
    fn crustacean_grv_arrival_is_throttled(desk: *mut RawDesk) -> i32;
    fn crustacean_grv_arrival_count_throttled(desk: *mut RawDesk);
    fn crustacean_grv_arrival_publish(desk: *mut RawDesk);
    fn crustacean_grv_renewing_drop(desk: *mut RawDesk);
    fn crustacean_grv_renewing_is_off(desk: *mut RawDesk) -> i32;
    fn crustacean_grv_renewing_refresh(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_grv_renewing_confirmed(desk: *mut RawDesk) -> f64;
    fn crustacean_grv_renewing_contacted(desk: *mut RawDesk) -> f64;
    fn crustacean_grv_renewing_describe(desk: *mut RawDesk, contact: RawContact, now: f64);
    fn crustacean_grv_renewing_read_version(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_grv_renewing_renewed(desk: *mut RawDesk, asked: f64, delay: f64);
    fn crustacean_grv_renewing_lament(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_grv_renewing_recover(desk: *mut RawDesk, fault: Outcome) -> *mut RawOperation;
    fn crustacean_grv_renewing_back_off(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_grv_renewing_fail(desk: *mut RawDesk, fault: Outcome);
}

#[derive(Clone)]
struct FlowLocating(Seat);

impl Hosted for FlowLocating {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Locating for FlowLocating {
    fn back_off(&self) -> Operation<()> {
        finished(unsafe { crustacean_grv_locating_back_off(self.0.raw()) })
    }

    fn count_request(&self) {
        unsafe { crustacean_grv_locating_count_request(self.0.raw()) };
    }

    fn proxies_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_grv_locating_proxies_changed(self.0.raw()) })
    }

    fn ask(&self) -> Operation<()> {
        finished(unsafe { crustacean_grv_locating_ask(self.0.raw()) })
    }

    fn accept(&self) -> Result<usize, Fault> {
        unsafe { crustacean_grv_locating_accept(self.0.raw()) }
            .result()
            .map(|places| places as usize)
    }

    fn remember(&self, shard: usize) -> Result<(), Fault> {
        unsafe { crustacean_grv_locating_remember(self.0.raw(), shard) }.finished()
    }

    fn conclude(&self) {
        unsafe { crustacean_grv_locating_conclude(self.0.raw()) };
    }

    fn lament_overload(&self, fault: Fault) {
        unsafe { crustacean_grv_locating_lament_overload(self.0.raw(), fault.into()) };
    }
}

#[derive(Clone)]
struct FlowWarming(Seat);

impl Hosted for FlowWarming {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Warming for FlowWarming {
    fn start(&self) -> Operation<()> {
        finished(unsafe { crustacean_grv_warming_start(self.0.raw()) })
    }

    fn locate(&self) -> Operation<()> {
        finished(unsafe { crustacean_grv_warming_locate(self.0.raw()) })
    }

    fn remainder(&self) -> Remainder {
        flagged(
            unsafe { crustacean_grv_warming_remainder(self.0.raw()) },
            Remainder::Some,
            Remainder::Nothing,
        )
    }

    fn most_ranges(&self) -> i64 {
        unsafe { crustacean_grv_warming_most_ranges(self.0.raw()) }
    }

    fn advance(&self) {
        unsafe { crustacean_grv_warming_advance(self.0.raw()) };
    }

    fn begin_reading(&self) {
        unsafe { crustacean_grv_warming_begin_reading(self.0.raw()) };
    }

    fn read_version(&self) -> Operation<()> {
        finished(unsafe { crustacean_grv_warming_read_version(self.0.raw()) })
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_grv_warming_recover(self.0.raw(), fault.into()) })
    }
}

#[derive(Clone)]
struct FlowConsulting(Seat);

impl Hosted for FlowConsulting {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Consulting for FlowConsulting {
    fn begin(&self) {
        unsafe { crustacean_grv_consulting_begin(self.0.raw()) };
    }

    fn prepare(&self) {
        unsafe { crustacean_grv_consulting_prepare(self.0.raw()) };
    }

    fn proxies_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_grv_consulting_proxies_changed(self.0.raw()) })
    }

    fn ask(&self) -> Operation<()> {
        finished(unsafe { crustacean_grv_consulting_ask(self.0.raw()) })
    }

    fn accept(&self) -> Result<Standing, Fault> {
        unsafe { crustacean_grv_consulting_accept(self.0.raw()) }
            .result()
            .map(|current| flagged(current as i32, Standing::Current, Standing::Stale))
    }

    fn complain(&self, fault: Fault) {
        unsafe { crustacean_grv_consulting_complain(self.0.raw(), fault.into()) };
    }
}

#[derive(Clone)]
struct FlowGathering(Seat);

impl Hosted for FlowGathering {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Gathering for FlowGathering {
    fn hear(&self) -> Operation<()> {
        finished(unsafe { crustacean_grv_gathering_hear(self.0.raw()) })
    }

    fn latency(&self) -> Operation<f64> {
        started(unsafe { crustacean_grv_gathering_latency(self.0.raw()) })
            .map_ok(f64::from_bits)
            .boxed_local()
    }

    fn collected(&self) -> Operation<()> {
        finished(unsafe { crustacean_grv_gathering_collected(self.0.raw()) })
    }

    fn take(&self) -> usize {
        unsafe { crustacean_grv_gathering_take(self.0.raw()) }
    }

    fn count_full(&self) {
        unsafe { crustacean_grv_gathering_count_full(self.0.raw()) };
    }

    fn count_expired(&self) {
        unsafe { crustacean_grv_gathering_count_expired(self.0.raw()) };
    }

    fn sample(&self, latency: f64) {
        unsafe { crustacean_grv_gathering_sample(self.0.raw(), latency) };
    }

    fn dispatch(&self) {
        unsafe { crustacean_grv_gathering_dispatch(self.0.raw()) };
    }
}

#[derive(Clone)]
struct FlowArrival(Seat);

impl Hosted for FlowArrival {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Arrival for FlowArrival {
    fn reply(&self) -> Operation<()> {
        finished(unsafe { crustacean_grv_arrival_reply(self.0.raw()) })
    }

    fn note(&self) {
        unsafe { crustacean_grv_arrival_note(self.0.raw()) };
    }

    fn is_locked_out(&self) -> bool {
        flagged(
            unsafe { crustacean_grv_arrival_is_locked_out(self.0.raw()) },
            true,
            false,
        )
    }

    fn count_completed(&self) -> Result<(), Fault> {
        unsafe { crustacean_grv_arrival_count_completed(self.0.raw()) }.finished()
    }

    fn is_throttled(&self) -> bool {
        flagged(
            unsafe { crustacean_grv_arrival_is_throttled(self.0.raw()) },
            true,
            false,
        )
    }

    fn count_throttled(&self) {
        unsafe { crustacean_grv_arrival_count_throttled(self.0.raw()) };
    }

    fn publish(&self) {
        unsafe { crustacean_grv_arrival_publish(self.0.raw()) };
    }
}

#[derive(Clone)]
struct FlowRenewing(Seat);

impl Hosted for FlowRenewing {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Renewing for FlowRenewing {
    fn is_off(&self) -> bool {
        flagged(
            unsafe { crustacean_grv_renewing_is_off(self.0.raw()) },
            true,
            false,
        )
    }

    fn refresh(&self) -> Operation<()> {
        finished(unsafe { crustacean_grv_renewing_refresh(self.0.raw()) })
    }

    fn confirmed(&self) -> f64 {
        unsafe { crustacean_grv_renewing_confirmed(self.0.raw()) }
    }

    fn contacted(&self) -> f64 {
        unsafe { crustacean_grv_renewing_contacted(self.0.raw()) }
    }

    fn describe(&self, contact: Contact, now: f64) {
        unsafe { crustacean_grv_renewing_describe(self.0.raw(), contact.into(), now) };
    }

    fn read_version(&self) -> Operation<()> {
        finished(unsafe { crustacean_grv_renewing_read_version(self.0.raw()) })
    }

    fn renewed(&self, asked: f64, delay: f64) {
        unsafe { crustacean_grv_renewing_renewed(self.0.raw(), asked, delay) };
    }

    fn lament(&self, fault: Fault) {
        unsafe { crustacean_grv_renewing_lament(self.0.raw(), fault.into()) };
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_grv_renewing_recover(self.0.raw(), fault.into()) })
    }

    fn back_off(&self) -> Operation<()> {
        finished(unsafe { crustacean_grv_renewing_back_off(self.0.raw()) })
    }

    fn fail(&self, fault: Fault) {
        unsafe { crustacean_grv_renewing_fail(self.0.raw(), fault.into()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_grv_locating_run(
    desk: *mut RawDesk,
    reach: Reach,
    completion: RawCompletion,
) -> u64 {
    completion.run(locate(
        FlowLocating(Seat::taken(desk, crustacean_grv_locating_drop)),
        reach,
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_grv_warming_run(
    desk: *mut RawDesk,
    ranges_per_request: i64,
    completion: RawCompletion,
) -> u64 {
    completion.run(warm(
        FlowWarming(Seat::taken(desk, crustacean_grv_warming_drop)),
        ranges_per_request,
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_grv_consulting_run(
    desk: *mut RawDesk,
    complains_always: i32,
    completion: RawCompletion,
) -> u64 {
    completion.run(consult(
        FlowConsulting(Seat::taken(desk, crustacean_grv_consulting_drop)),
        flagged(complains_always, Complaints::All, Complaints::Unexpected),
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_grv_gathering_run(
    desk: *mut RawDesk,
    most_requests: usize,
    longest: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(gather(
        FlowGathering(Seat::taken(desk, crustacean_grv_gathering_drop)),
        BatchPolicy {
            most_requests,
            longest,
        },
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_grv_arrival_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(arrive(FlowArrival(Seat::taken(
        desk,
        crustacean_grv_arrival_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_grv_renewing_run(
    desk: *mut RawDesk,
    longest_lag: f64,
    longest_silence: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(renew(
        FlowRenewing(Seat::taken(desk, crustacean_grv_renewing_drop)),
        Freshness {
            longest_lag,
            longest_silence,
        },
    ))
}
