use std::ffi::c_void;

use crustacean_cluster_controller::{
    audit::{Audit, AuditDesk, Distributor, conduct, receive_audits},
    news::{Knowledge, Subscription, deliver},
};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::flagged,
};

type RawSubscription = c_void;
type RawAuditDesk = c_void;
type RawAudit = c_void;

unsafe extern "C-unwind" {
    fn crustacean_subscription_drop(subscription: *mut RawSubscription);
    fn crustacean_subscription_is_current(subscription: *mut RawSubscription) -> i32;
    fn crustacean_subscription_change(subscription: *mut RawSubscription) -> *mut RawOperation;
    fn crustacean_subscription_deliver(subscription: *mut RawSubscription);
    fn crustacean_audit_desk_drop(desk: *mut RawAuditDesk);
    fn crustacean_audit_desk_request(desk: *mut RawAuditDesk) -> *mut RawOperation;
    fn crustacean_audit_desk_acknowledge(desk: *mut RawAuditDesk);
    fn crustacean_audit_desk_accept(desk: *mut RawAuditDesk) -> Outcome;
    fn crustacean_audit_drop(audit: *mut RawAudit);
    fn crustacean_audit_has_distributor(audit: *mut RawAudit) -> i32;
    fn crustacean_audit_change(audit: *mut RawAudit) -> *mut RawOperation;
    fn crustacean_audit_begin(audit: *mut RawAudit);
    fn crustacean_audit_perform(audit: *mut RawAudit) -> *mut RawOperation;
    fn crustacean_audit_conclude(audit: *mut RawAudit) -> Outcome;
    fn crustacean_audit_fail(audit: *mut RawAudit, fault: Outcome);
}

struct FlowSubscription {
    host: FlowHost,
    raw: *mut RawSubscription,
}

impl Drop for FlowSubscription {
    fn drop(&mut self) {
        unsafe { crustacean_subscription_drop(self.raw) };
    }
}

impl Subscription for FlowSubscription {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn knowledge(&self) -> Knowledge {
        let current = unsafe { crustacean_subscription_is_current(self.raw) };
        flagged(current, Knowledge::Current, Knowledge::Outdated)
    }

    fn change(&self) -> Operation<()> {
        finished(unsafe { crustacean_subscription_change(self.raw) })
    }

    fn deliver(&self) {
        unsafe { crustacean_subscription_deliver(self.raw) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_deliver_news(
    subscription: *mut RawSubscription,
    patience: f64,
    completion: RawCompletion,
) -> u64 {
    let subscription = FlowSubscription {
        host: FlowHost { id: [0, 0] },
        raw: subscription,
    };
    completion.run(deliver(subscription, patience))
}

struct FlowAuditDesk(*mut RawAuditDesk);

impl Drop for FlowAuditDesk {
    fn drop(&mut self) {
        unsafe { crustacean_audit_desk_drop(self.0) };
    }
}

impl AuditDesk for FlowAuditDesk {
    fn request(&self) -> Operation<()> {
        finished(unsafe { crustacean_audit_desk_request(self.0) })
    }

    fn acknowledge(&self) {
        unsafe { crustacean_audit_desk_acknowledge(self.0) };
    }

    fn accept(&self) -> Result<(), Fault> {
        unsafe { crustacean_audit_desk_accept(self.0) }.finished()
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_receive_audits(
    desk: *mut RawAuditDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(receive_audits(FlowAuditDesk(desk)))
}

struct FlowAudit(*mut RawAudit);

impl Drop for FlowAudit {
    fn drop(&mut self) {
        unsafe { crustacean_audit_drop(self.0) };
    }
}

impl Audit for FlowAudit {
    fn distributor(&self) -> Distributor {
        let serving = unsafe { crustacean_audit_has_distributor(self.0) };
        flagged(serving, Distributor::Serving, Distributor::Awaited)
    }

    fn change(&self) -> Operation<()> {
        finished(unsafe { crustacean_audit_change(self.0) })
    }

    fn begin(&self) {
        unsafe { crustacean_audit_begin(self.0) };
    }

    fn perform(&self) -> Operation<()> {
        finished(unsafe { crustacean_audit_perform(self.0) })
    }

    fn conclude(&self) -> Result<(), Fault> {
        unsafe { crustacean_audit_conclude(self.0) }.finished()
    }

    fn fail(&self, fault: Fault) {
        unsafe { crustacean_audit_fail(self.0, Outcome::from(fault)) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_conduct_audit(
    audit: *mut RawAudit,
    completion: RawCompletion,
) -> u64 {
    completion.run(conduct(FlowAudit(audit)))
}
