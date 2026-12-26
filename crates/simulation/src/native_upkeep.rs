use bytes::Bytes;
use crustacean_exported::exported;
use crustacean_native_client::{
    caches::{Border, Cached, Following, Mark, Relabeling, follow, relabel},
    greeting::{Coordinator, Greeting, News, greet},
    quarantine::{Quarantine, Suspect, quarantine},
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};

use crate::{
    desk::{RawDesk, Seat},
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Items, collected, flagged},
};

#[repr(C)]
pub struct RawSpan {
    begin: Items<u8>,
    end: Items<u8>,
}

impl From<&Cached> for RawSpan {
    fn from(cached: &Cached) -> Self {
        Self {
            begin: cached.begin.as_ref().into(),
            end: cached.end.as_ref().into(),
        }
    }
}

#[repr(C)]
pub struct RawBorder {
    key: Items<u8>,
    mark: i32,
}

impl From<RawBorder> for Border {
    fn from(raw: RawBorder) -> Self {
        Self {
            key: Bytes::copy_from_slice(unsafe { raw.key.as_slice() }),
            mark: match raw.mark {
                0 => Mark::Cached,
                1 => Mark::Uncached,
                _ => Mark::Strange,
            },
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_upkeep_relabeling_drop(desk: *mut RawDesk);
    fn crustacean_upkeep_relabeling_let_go(desk: *mut RawDesk);
    fn crustacean_upkeep_relabeling_triggered(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upkeep_relabeling_renew(desk: *mut RawDesk);
    fn crustacean_upkeep_relabeling_read(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upkeep_relabeling_borders(desk: *mut RawDesk, borders: Collector<RawBorder>);
    fn crustacean_upkeep_relabeling_relabel(desk: *mut RawDesk, span: RawSpan);
    fn crustacean_upkeep_relabeling_forget_servers(desk: *mut RawDesk);
    fn crustacean_upkeep_relabeling_recover(
        desk: *mut RawDesk,
        fault: Outcome,
    ) -> *mut RawOperation;
    fn crustacean_upkeep_relabeling_complain(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_upkeep_following_drop(desk: *mut RawDesk);
    fn crustacean_upkeep_following_triggered(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upkeep_following_refresh(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upkeep_following_adopt(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upkeep_following_relax(desk: *mut RawDesk);
    fn crustacean_upkeep_following_recover(desk: *mut RawDesk, fault: Outcome)
    -> *mut RawOperation;
    fn crustacean_upkeep_following_back_off(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upkeep_following_complain(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_upkeep_quarantine_drop(desk: *mut RawDesk);
    fn crustacean_upkeep_quarantine_hear(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upkeep_quarantine_suspect(desk: *mut RawDesk) -> i32;
    fn crustacean_upkeep_quarantine_begin(desk: *mut RawDesk);
    fn crustacean_upkeep_quarantine_write(desk: *mut RawDesk);
    fn crustacean_upkeep_quarantine_commit(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upkeep_quarantine_recover(
        desk: *mut RawDesk,
        fault: Outcome,
    ) -> *mut RawOperation;
    fn crustacean_upkeep_quarantine_give_up(desk: *mut RawDesk);
    fn crustacean_upkeep_quarantine_let_go(desk: *mut RawDesk);
    fn crustacean_upkeep_greeting_drop(desk: *mut RawDesk);
    fn crustacean_upkeep_greeting_coordinator(desk: *mut RawDesk) -> i32;
    fn crustacean_upkeep_greeting_changed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upkeep_greeting_resolve(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upkeep_greeting_connect(desk: *mut RawDesk);
    fn crustacean_upkeep_greeting_answered(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upkeep_greeting_answer(desk: *mut RawDesk) -> i32;
    fn crustacean_upkeep_greeting_packet_seen(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_upkeep_greeting_packet(desk: *mut RawDesk) -> i32;
}

#[derive(Clone)]
struct FlowRelabeling(Seat);

impl Hosted for FlowRelabeling {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Relabeling for FlowRelabeling {
    fn let_go(&self) {
        unsafe { crustacean_upkeep_relabeling_let_go(self.0.raw()) };
    }

    fn triggered(&self) -> Operation<()> {
        finished(unsafe { crustacean_upkeep_relabeling_triggered(self.0.raw()) })
    }

    fn renew(&self) {
        unsafe { crustacean_upkeep_relabeling_renew(self.0.raw()) };
    }

    fn read(&self) -> Operation<()> {
        finished(unsafe { crustacean_upkeep_relabeling_read(self.0.raw()) })
    }

    fn borders(&self) -> Vec<Border> {
        collected(|borders| unsafe { crustacean_upkeep_relabeling_borders(self.0.raw(), borders) })
    }

    fn relabel(&self, span: &Cached) {
        unsafe { crustacean_upkeep_relabeling_relabel(self.0.raw(), span.into()) };
    }

    fn forget_servers(&self) {
        unsafe { crustacean_upkeep_relabeling_forget_servers(self.0.raw()) };
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_upkeep_relabeling_recover(self.0.raw(), fault.into()) })
    }

    fn complain(&self, fault: Fault) {
        unsafe { crustacean_upkeep_relabeling_complain(self.0.raw(), fault.into()) };
    }
}

#[derive(Clone)]
struct FlowFollowing(Seat);

impl Hosted for FlowFollowing {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Following for FlowFollowing {
    fn triggered(&self) -> Operation<()> {
        finished(unsafe { crustacean_upkeep_following_triggered(self.0.raw()) })
    }

    fn refresh(&self) -> Operation<()> {
        finished(unsafe { crustacean_upkeep_following_refresh(self.0.raw()) })
    }

    fn adopt(&self) -> Operation<()> {
        finished(unsafe { crustacean_upkeep_following_adopt(self.0.raw()) })
    }

    fn relax(&self) {
        unsafe { crustacean_upkeep_following_relax(self.0.raw()) };
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_upkeep_following_recover(self.0.raw(), fault.into()) })
    }

    fn back_off(&self) -> Operation<()> {
        finished(unsafe { crustacean_upkeep_following_back_off(self.0.raw()) })
    }

    fn complain(&self, fault: Fault) {
        unsafe { crustacean_upkeep_following_complain(self.0.raw(), fault.into()) };
    }
}

#[derive(Clone)]
struct FlowQuarantine(Seat);

impl Hosted for FlowQuarantine {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Quarantine for FlowQuarantine {
    fn hear(&self) -> Operation<()> {
        finished(unsafe { crustacean_upkeep_quarantine_hear(self.0.raw()) })
    }

    fn suspect(&self) -> Suspect {
        flagged(
            unsafe { crustacean_upkeep_quarantine_suspect(self.0.raw()) },
            Suspect::Known,
            Suspect::Gone,
        )
    }

    fn begin(&self) {
        unsafe { crustacean_upkeep_quarantine_begin(self.0.raw()) };
    }

    fn write(&self) {
        unsafe { crustacean_upkeep_quarantine_write(self.0.raw()) };
    }

    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_upkeep_quarantine_commit(self.0.raw()) })
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_upkeep_quarantine_recover(self.0.raw(), fault.into()) })
    }

    fn give_up(&self) {
        unsafe { crustacean_upkeep_quarantine_give_up(self.0.raw()) };
    }

    fn let_go(&self) {
        unsafe { crustacean_upkeep_quarantine_let_go(self.0.raw()) };
    }
}

#[derive(Clone)]
struct FlowGreeting(Seat);

impl Hosted for FlowGreeting {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Greeting for FlowGreeting {
    fn coordinator(&self) -> Coordinator {
        flagged(
            unsafe { crustacean_upkeep_greeting_coordinator(self.0.raw()) },
            Coordinator::Known,
            Coordinator::Unknown,
        )
    }

    fn changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_upkeep_greeting_changed(self.0.raw()) })
    }

    fn resolve(&self) -> Option<Operation<()>> {
        let operation = unsafe { crustacean_upkeep_greeting_resolve(self.0.raw()) };
        (!operation.is_null()).then(|| finished(operation))
    }

    fn connect(&self) {
        unsafe { crustacean_upkeep_greeting_connect(self.0.raw()) };
    }

    fn answered(&self) -> Operation<()> {
        finished(unsafe { crustacean_upkeep_greeting_answered(self.0.raw()) })
    }

    fn answer(&self) -> News {
        flagged(
            unsafe { crustacean_upkeep_greeting_answer(self.0.raw()) },
            News::Protocol,
            News::Nothing,
        )
    }

    fn packet_seen(&self) -> Operation<()> {
        finished(unsafe { crustacean_upkeep_greeting_packet_seen(self.0.raw()) })
    }

    fn packet(&self) -> News {
        flagged(
            unsafe { crustacean_upkeep_greeting_packet(self.0.raw()) },
            News::Protocol,
            News::Nothing,
        )
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_upkeep_relabeling_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(relabel(FlowRelabeling(Seat::taken(
        desk,
        crustacean_upkeep_relabeling_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_upkeep_following_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(follow(FlowFollowing(Seat::taken(
        desk,
        crustacean_upkeep_following_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_upkeep_quarantine_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(quarantine(FlowQuarantine(Seat::taken(
        desk,
        crustacean_upkeep_quarantine_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_upkeep_greeting_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(greet(FlowGreeting(Seat::taken(
        desk,
        crustacean_upkeep_greeting_drop,
    ))))
}
