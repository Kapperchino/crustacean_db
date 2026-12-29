use std::{ffi::c_void, rc::Rc};

use crustacean_balancing::{
    balancer::balance,
    comparison::{Agreement, Ballot, Examination, Side},
    errand::Terms,
    model::Model,
    outage::Outage,
    proxies::ask_any,
    rules::Rules,
    shares::{Basis, Shares},
    team::{Answer, Appraisal, Delivery, Distance, Freshness, Panel, Team, Trouble},
};
use crustacean_exported::exported;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_transport::{failure::Endpoint, station::Availability};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Delivery as Deliver, Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::{Collector, Items, collected, flagged, written},
    transport::RawEndpoint,
};

type RawPanel = c_void;
type RawPending = c_void;
type RawAnswer = c_void;
type RawExamination = c_void;
type RawTwin = c_void;

const NOBODY: FlowHost = FlowHost { id: [0, 0] };

#[repr(C)]
struct RawAppraisal {
    penalty: f64,
    load: i64,
    trouble: Outcome,
    is_lost: i32,
    is_balanced: i32,
    is_measured: i32,
}

struct RawAsked(*mut RawOperation);

impl From<*mut RawOperation> for RawAsked {
    fn from(operation: *mut RawOperation) -> Self {
        Self(operation)
    }
}

unsafe extern "C-unwind" {
    fn crustacean_balancing_rules(rules: *mut Rules);
    fn crustacean_outage_times() -> &'static Outage;
    fn crustacean_twin_drop(twin: *mut RawTwin);

    fn crustacean_panel_drop(panel: *mut RawPanel);
    fn crustacean_panel_size(panel: *mut RawPanel) -> i32;
    fn crustacean_panel_nearby(panel: *mut RawPanel) -> i32;
    fn crustacean_panel_distance(panel: *mut RawPanel, member: i32) -> Distance;
    fn crustacean_panel_is_fresh(panel: *mut RawPanel) -> Freshness;
    fn crustacean_panel_describe(panel: *mut RawPanel, text: Collector<Items<u8>>);
    fn crustacean_panel_endpoint(panel: *mut RawPanel, member: i32) -> RawEndpoint;
    fn crustacean_panel_has_failed(panel: *mut RawPanel, member: i32) -> i32;
    fn crustacean_panel_returns(panel: *mut RawPanel, member: i32) -> *mut RawOperation;
    fn crustacean_panel_ask(panel: *mut RawPanel, member: i32) -> *mut RawPending;
    fn crustacean_panel_renew(panel: *mut RawPanel);
    fn crustacean_panel_examine(
        panel: *mut RawPanel,
        twin: *const RawTwin,
        primary: *const RawPending,
        token: u64,
    ) -> *mut RawExamination;

    fn crustacean_pending_drop(pending: *mut RawPending);
    fn crustacean_pending_answer(pending: *const RawPending) -> *mut RawOperation;
    fn crustacean_balanced_answer_drop(answer: *mut RawAnswer);
    fn crustacean_balanced_answer_appraisal(answer: *const RawAnswer) -> RawAppraisal;

    fn crustacean_examination_drop(examination: *mut RawExamination);
    fn crustacean_examination_hear(
        examination: *mut RawExamination,
        side: Side,
    ) -> *mut RawOperation;
    fn crustacean_examination_twin(examination: *mut RawExamination) -> u64;
    fn crustacean_examination_count(examination: *mut RawExamination, is_timeout: i32);
    fn crustacean_examination_blame(examination: *mut RawExamination, side: Side, code: i32);
    fn crustacean_examination_record(examination: *mut RawExamination, primary: f64, twin: f64);
    fn crustacean_examination_agree(
        examination: *mut RawExamination,
        first: *const RawAnswer,
        second: *const RawAnswer,
    ) -> Agreement;
    fn crustacean_examination_team_size(examination: *mut RawExamination) -> i32;
    fn crustacean_examination_ask_others(
        examination: *mut RawExamination,
        asked: Collector<*mut RawOperation>,
    );
    fn crustacean_examination_note_mismatch(examination: *mut RawExamination);
    fn crustacean_examination_note_ballot(examination: *mut RawExamination, ballot: Ballot);
    fn crustacean_examination_report(
        examination: *mut RawExamination,
        primary: *const RawAnswer,
        twin: *const RawAnswer,
    );
}

struct Handle {
    raw: *mut c_void,
    release: unsafe extern "C-unwind" fn(*mut c_void),
}

impl Drop for Handle {
    fn drop(&mut self) {
        unsafe { (self.release)(self.raw) };
    }
}

pub struct FlowAnswer(Option<Handle>);

impl FlowAnswer {
    fn received(raw: u64) -> Self {
        Self(Some(Handle {
            raw: raw as *mut c_void,
            release: crustacean_balanced_answer_drop,
        }))
    }

    fn raw(&self) -> *const RawAnswer {
        self.0
            .as_ref()
            .map_or(std::ptr::null(), |handle| handle.raw.cast_const())
    }

    fn read(&self) -> RawAppraisal {
        unsafe { crustacean_balanced_answer_appraisal(self.raw()) }
    }
}

impl Answer for FlowAnswer {
    fn appraisal(&self) -> Appraisal {
        let read = self.read();
        let trouble = read
            .trouble
            .finished()
            .err()
            .map(|fault| match read.is_lost {
                0 => Trouble::Refused(fault),
                _ => Trouble::Lost(fault),
            });
        Appraisal {
            penalty: (read.is_balanced != 0).then_some(read.penalty),
            trouble,
        }
    }

    fn load(&self) -> Option<i64> {
        let read = self.read();
        (read.is_measured != 0).then_some(read.load)
    }
}

impl Deliver for FlowAnswer {
    fn deliver(mut self, _completion: &RawCompletion) -> u64 {
        let handle = self.0.take();
        handle.map_or(0, |handle| std::mem::ManuallyDrop::new(handle).raw as u64)
    }
}

fn answered(operation: *mut RawOperation) -> Operation<FlowAnswer> {
    started(operation)
        .map_ok(FlowAnswer::received)
        .boxed_local()
}

#[derive(Clone)]
struct FlowPanel(Rc<Handle>);

impl FlowPanel {
    fn taken(raw: *mut RawPanel) -> Self {
        Self(Rc::new(Handle {
            raw,
            release: crustacean_panel_drop,
        }))
    }

    fn raw(&self) -> *mut RawPanel {
        self.0.raw
    }
}

impl Hosted for FlowPanel {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &NOBODY
    }
}

impl Panel for FlowPanel {
    type Pending = Rc<Handle>;
    type Answer = FlowAnswer;

    fn len(&self) -> usize {
        unsafe { crustacean_panel_size(self.raw()) as usize }
    }

    fn endpoint(&self, member: usize) -> Endpoint {
        unsafe { crustacean_panel_endpoint(self.raw(), member as i32) }.into()
    }

    fn availability(&self, member: usize) -> Availability {
        flagged(
            unsafe { crustacean_panel_has_failed(self.raw(), member as i32) },
            Availability::Failed,
            Availability::Available,
        )
    }

    fn becomes_available(&self, member: usize) -> Operation<()> {
        finished(unsafe { crustacean_panel_returns(self.raw(), member as i32) })
    }

    fn ask(&self, member: usize) -> Rc<Handle> {
        Rc::new(Handle {
            raw: unsafe { crustacean_panel_ask(self.raw(), member as i32) },
            release: crustacean_pending_drop,
        })
    }

    fn answer(&self, pending: &Rc<Handle>) -> Operation<FlowAnswer> {
        answered(unsafe { crustacean_pending_answer(pending.raw) })
    }

    fn renew(&self) {
        unsafe { crustacean_panel_renew(self.raw()) };
    }
}

impl Team for FlowPanel {
    type Twin = Rc<Handle>;
    type Examination = FlowExamination;

    fn nearby(&self) -> usize {
        unsafe { crustacean_panel_nearby(self.raw()) as usize }
    }

    fn distance(&self, member: usize) -> Distance {
        unsafe { crustacean_panel_distance(self.raw(), member as i32) }
    }

    fn freshness(&self) -> Freshness {
        unsafe { crustacean_panel_is_fresh(self.raw()) }
    }

    fn describe(&self) -> String {
        written(|text| unsafe { crustacean_panel_describe(self.raw(), text) })
    }

    fn examine(&self, twin: &Rc<Handle>, primary: &Rc<Handle>, token: u64) -> FlowExamination {
        FlowExamination(Rc::new(Handle {
            raw: unsafe { crustacean_panel_examine(self.raw(), twin.raw, primary.raw, token) },
            release: crustacean_examination_drop,
        }))
    }
}

#[derive(Clone)]
struct FlowExamination(Rc<Handle>);

impl Hosted for FlowExamination {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &NOBODY
    }
}

impl Examination for FlowExamination {
    type Answer = FlowAnswer;

    fn hear(&self, side: Side) -> Operation<FlowAnswer> {
        answered(unsafe { crustacean_examination_hear(self.0.raw, side) })
    }

    fn twin_id(&self) -> String {
        format!("{:016x}", unsafe {
            crustacean_examination_twin(self.0.raw)
        })
    }

    fn count_request(&self) {
        unsafe { crustacean_examination_count(self.0.raw, 0) };
    }

    fn count_timeout(&self) {
        unsafe { crustacean_examination_count(self.0.raw, 1) };
    }

    fn blame(&self, side: Side, fault: Fault) {
        unsafe { crustacean_examination_blame(self.0.raw, side, fault.code.0) };
    }

    fn record_latency(&self, primary: f64, twin: f64) {
        unsafe { crustacean_examination_record(self.0.raw, primary, twin) };
    }

    fn compare(&self, first: &FlowAnswer, second: &FlowAnswer) -> Agreement {
        unsafe { crustacean_examination_agree(self.0.raw, first.raw(), second.raw()) }
    }

    fn team_size(&self) -> usize {
        unsafe { crustacean_examination_team_size(self.0.raw) as usize }
    }

    fn ask_others(&self) -> Vec<Operation<FlowAnswer>> {
        let asked: Vec<RawAsked> =
            collected(|asked| unsafe { crustacean_examination_ask_others(self.0.raw, asked) });
        asked
            .into_iter()
            .map(|RawAsked(operation)| answered(operation))
            .collect()
    }

    fn note_mismatch(&self) {
        unsafe { crustacean_examination_note_mismatch(self.0.raw) };
    }

    fn note_ballot(&self, ballot: Ballot) {
        unsafe { crustacean_examination_note_ballot(self.0.raw, ballot) };
    }

    fn report_mismatch(&self, primary: &FlowAnswer, twin: &FlowAnswer) {
        unsafe { crustacean_examination_report(self.0.raw, primary.raw(), twin.raw()) };
    }
}

type FlowModel = Model<FlowHost, Rc<Handle>>;

fn rules() -> Rules {
    let mut rules = std::mem::MaybeUninit::uninit();
    unsafe {
        crustacean_balancing_rules(rules.as_mut_ptr());
        rules.assume_init()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_queue_model_open() -> *mut FlowModel {
    Box::into_raw(Box::new(Model::new(NOBODY, rules())))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_queue_model_close(model: *mut FlowModel) {
    unsafe { Box::from_raw(model) }.close();
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_queue_model_pair(
    model: &FlowModel,
    token: u64,
    twin: *mut RawTwin,
) {
    model.pair(
        token,
        Rc::new(Handle {
            raw: twin,
            release: crustacean_twin_drop,
        }),
    );
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_queue_model_unpair(model: &FlowModel, token: u64) {
    model.unpair(token);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_queue_model_twin(
    model: &FlowModel,
    token: u64,
) -> *const RawTwin {
    let twin = model.twin(token);
    twin.map_or(std::ptr::null(), |twin| twin.raw.cast_const())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_queue_model_finish_later(
    model: &FlowModel,
    work: *mut RawOperation,
) {
    model.finish_later(finished(work));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_shares_open(
    count: usize,
    balances_requests: i32,
) -> *mut Rc<Shares> {
    let basis = flagged(balances_requests, Basis::Requests, Basis::Processor);
    let shares = Shares::new(NOBODY, rules(), basis, count);
    Box::into_raw(Box::new(Rc::new(shares)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_shares_close(shares: *mut Rc<Shares>) {
    drop(unsafe { Box::from_raw(shares) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_balance(
    panel: *mut RawPanel,
    model: Option<&FlowModel>,
    at_most_once: i32,
    completion: RawCompletion,
) -> u64 {
    let terms = Terms {
        team: FlowPanel::taken(panel),
        model: model.cloned(),
        rules: rules(),
        delivery: flagged(at_most_once, Delivery::AtMostOnce, Delivery::AtLeastOnce),
    };
    completion.run(balance(terms, unsafe { crustacean_outage_times() }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_ask_any(
    panel: *mut RawPanel,
    shares: &Rc<Shares>,
    at_most_once: i32,
    completion: RawCompletion,
) -> u64 {
    let delivery = flagged(at_most_once, Delivery::AtMostOnce, Delivery::AtLeastOnce);
    let panel = FlowPanel::taken(panel);
    completion.run(ask_any(panel, shares.clone(), rules(), delivery))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_outage_endure(
    recovered: *mut RawOperation,
    completion: RawCompletion,
) -> u64 {
    let outage = unsafe { crustacean_outage_times() };
    let recovered = finished(recovered);
    completion.run(async move { outage.endure(&NOBODY, &rules(), recovered).await })
}
