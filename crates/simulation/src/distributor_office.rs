use std::{ffi::c_void, ptr::NonNull};

use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_shard_movement::office::{
    Call, DistributorOffice, EXPECTED_ENDS, ExclusionDesk, Extent, MetricsDesk, Progress, Safety,
    answer_metrics, check_exclusion, hold_office,
};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    memory::{Collector, collected, flagged},
};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawExclusionDesk {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawMetricsDesk {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawSafety {
    outcome: Outcome,
    is_safe: i32,
}

unsafe extern "C-unwind" {
    fn crustacean_distributor_office_drop(office: *mut RawOffice);
    fn crustacean_distributor_office_open(office: *mut RawOffice) -> Outcome;
    fn crustacean_distributor_office_listen(
        office: *mut RawOffice,
        call: Call,
    ) -> *mut RawOperation;
    fn crustacean_distributor_office_halt(office: *mut RawOffice);
    fn crustacean_distributor_office_answer(office: *mut RawOffice, call: Call) -> Outcome;
    fn crustacean_distributor_office_report_death(office: *mut RawOffice, fault: Outcome);
    fn crustacean_distributor_office_report_error(office: *mut RawOffice, fault: Outcome);

    fn crustacean_exclusion_desk_drop(desk: *mut RawExclusionDesk);
    fn crustacean_exclusion_desk_report(desk: *mut RawExclusionDesk, progress: Progress);
    fn crustacean_exclusion_desk_find_servers(desk: *mut RawExclusionDesk) -> *mut RawOperation;
    fn crustacean_exclusion_desk_teams(desk: *mut RawExclusionDesk) -> i64;
    fn crustacean_exclusion_desk_weigh(desk: *mut RawExclusionDesk) -> RawSafety;
    fn crustacean_exclusion_desk_answer(desk: *mut RawExclusionDesk, safety: Safety);

    fn crustacean_distributor_metrics_drop(desk: *mut RawMetricsDesk);
    fn crustacean_distributor_metrics_ask(desk: *mut RawMetricsDesk) -> *mut RawOperation;
    fn crustacean_distributor_metrics_wants_middle(desk: *mut RawMetricsDesk) -> i32;
    fn crustacean_distributor_metrics_sizes(desk: *mut RawMetricsDesk, visitor: Collector<i64>);
    fn crustacean_distributor_metrics_answer(desk: *mut RawMetricsDesk);
    fn crustacean_distributor_metrics_answer_middle(desk: *mut RawMetricsDesk, size: i64);
    fn crustacean_distributor_metrics_refuse(desk: *mut RawMetricsDesk, fault: Outcome);
}

struct FlowOffice(NonNull<RawOffice>);

impl Drop for FlowOffice {
    fn drop(&mut self) {
        unsafe { crustacean_distributor_office_drop(self.0.as_ptr()) };
    }
}

impl DistributorOffice for FlowOffice {
    fn open(&self) -> Result<(), Fault> {
        unsafe { crustacean_distributor_office_open(self.0.as_ptr()) }.finished()
    }

    fn listen(&self, call: Call) -> Operation<()> {
        finished(unsafe { crustacean_distributor_office_listen(self.0.as_ptr(), call) })
    }

    fn halt(&self) {
        unsafe { crustacean_distributor_office_halt(self.0.as_ptr()) };
    }

    fn answer(&self, call: Call) -> Result<(), Fault> {
        unsafe { crustacean_distributor_office_answer(self.0.as_ptr(), call) }.finished()
    }

    fn report_death(&self, fault: &Fault) {
        let fault = Outcome::from(*fault);
        unsafe { crustacean_distributor_office_report_death(self.0.as_ptr(), fault) };
    }

    fn report_error(&self, fault: &Fault) {
        let fault = Outcome::from(*fault);
        unsafe { crustacean_distributor_office_report_error(self.0.as_ptr(), fault) };
    }
}

struct FlowExclusionDesk(NonNull<RawExclusionDesk>);

impl Drop for FlowExclusionDesk {
    fn drop(&mut self) {
        unsafe { crustacean_exclusion_desk_drop(self.0.as_ptr()) };
    }
}

impl ExclusionDesk for FlowExclusionDesk {
    fn report(&self, progress: Progress) {
        unsafe { crustacean_exclusion_desk_report(self.0.as_ptr(), progress) };
    }

    fn find_servers(&self) -> Operation<()> {
        finished(unsafe { crustacean_exclusion_desk_find_servers(self.0.as_ptr()) })
    }

    fn teams(&self) -> Option<usize> {
        usize::try_from(unsafe { crustacean_exclusion_desk_teams(self.0.as_ptr()) }).ok()
    }

    fn weigh(&self) -> Result<Safety, Fault> {
        let weighed = unsafe { crustacean_exclusion_desk_weigh(self.0.as_ptr()) };
        weighed
            .outcome
            .finished()
            .map(|()| flagged(weighed.is_safe, Safety::Safe, Safety::Unsafe))
    }

    fn answer(&self, safety: Safety) {
        unsafe { crustacean_exclusion_desk_answer(self.0.as_ptr(), safety) };
    }
}

struct FlowMetricsDesk(NonNull<RawMetricsDesk>);

impl Drop for FlowMetricsDesk {
    fn drop(&mut self) {
        unsafe { crustacean_distributor_metrics_drop(self.0.as_ptr()) };
    }
}

impl MetricsDesk for FlowMetricsDesk {
    fn ask(&self) -> Operation<()> {
        finished(unsafe { crustacean_distributor_metrics_ask(self.0.as_ptr()) })
    }

    fn extent(&self) -> Extent {
        let wants_middle = unsafe { crustacean_distributor_metrics_wants_middle(self.0.as_ptr()) };
        flagged(wants_middle, Extent::MiddleOnly, Extent::Everything)
    }

    fn sizes(&self) -> Vec<i64> {
        collected::<i64, i64>(|visitor| unsafe {
            crustacean_distributor_metrics_sizes(self.0.as_ptr(), visitor);
        })
    }

    fn answer(&self) {
        unsafe { crustacean_distributor_metrics_answer(self.0.as_ptr()) };
    }

    fn answer_middle(&self, size: i64) {
        unsafe { crustacean_distributor_metrics_answer_middle(self.0.as_ptr(), size) };
    }

    fn refuse(&self, fault: &Fault) {
        unsafe { crustacean_distributor_metrics_refuse(self.0.as_ptr(), Outcome::from(*fault)) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_distributor_expected_ends(
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, i32),
) {
    Collector::new(context, visit).extend(EXPECTED_ENDS.map(|code| code.0));
}

#[exported]
pub extern "C-unwind" fn crustacean_distributor_office_hold(
    office: NonNull<RawOffice>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(hold_office(FlowOffice(office)))
}

#[exported]
pub extern "C-unwind" fn crustacean_exclusion_desk_hold(
    desk: NonNull<RawExclusionDesk>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(check_exclusion(FlowExclusionDesk(desk)))
}

#[exported]
pub extern "C-unwind" fn crustacean_distributor_metrics_hold(
    desk: NonNull<RawMetricsDesk>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(answer_metrics(FlowMetricsDesk(desk)))
}
