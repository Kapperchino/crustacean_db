use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_exported::exported;
use crustacean_inspection::{
    activity::{Overlay, Overview, Paced, Proxies, page_cache, workload},
    cluster::{Expectation, Ledger, Milestones, data, protocols, recovery},
    correspondence::{Correspondent, Office, Subject, dossiers, latest_from_all},
    granules::{Archivist, Granules, LogSpan, granules, restoration},
    keeper::health,
    notebook::Notebook,
    rounds::{Motion, Motions, Rounds, Scope, Span, rounds},
    settings::{Urgency, Wiggles},
};
use crustacean_runtime::{
    codec::Coded,
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_status::{json::Object, reading::Fields};
use futures::{FutureExt, TryFutureExt};

use crate::{
    database::RawDatabase,
    flow::{RawCompletion, RawOperation, fetched},
    host::FlowHost,
    inspection::{FlowNotebook, FlowResult, RawNotebook, RawOptional, document},
    management::database,
    memory::Items,
    status::{Section, asked},
};

type RawWorker = c_void;
type RawInquiry = c_void;
type RawSection = c_void;
type RawResult = c_void;

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawCorrespondence {
    notebook: RawNotebook,
    figure: *mut i32,
    overlays: [*mut RawSection; 3],
}

#[repr(C)]
pub struct RawSubject {
    worker: *const RawWorker,
    id: Items<u8>,
}

#[repr(C)]
struct RawMotion {
    state: i32,
    since: f64,
}

#[repr(C)]
struct RawMotions {
    primary: RawMotion,
    remote: RawMotion,
}

impl From<Motions> for RawMotions {
    fn from(Motions { primary, remote }: Motions) -> Self {
        Self {
            primary: primary.into(),
            remote: remote.into(),
        }
    }
}

impl From<Motion> for RawMotion {
    fn from(Motion { state, since }: Motion) -> Self {
        Self { state, since }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_inspection_worker_copy(worker: *const RawWorker) -> *mut RawWorker;
    fn crustacean_inspection_worker_drop(worker: *mut RawWorker);
    fn crustacean_inspection_ask(worker: *const RawWorker, event: Items<u8>) -> *mut RawOperation;
    fn crustacean_inspection_overlay(section: *mut RawSection, addition: Items<u8>);
    fn crustacean_inspection_mutation_log() -> *mut RawOperation;
    fn crustacean_inspection_log_span(url: Items<u8>) -> *mut RawOperation;
    fn crustacean_inquiry_start(inquiry: *const RawInquiry) -> *mut RawOperation;
    fn crustacean_inquiry_drop(inquiry: *mut RawInquiry);
    fn crustacean_inspection_rounds(
        primary: RawOptional,
        remote: RawOptional,
        motions: RawMotions,
    ) -> *mut RawResult;
}

struct Informant(NonNull<RawWorker>);

impl Drop for Informant {
    fn drop(&mut self) {
        unsafe { crustacean_inspection_worker_drop(self.0.as_ptr()) };
    }
}

#[derive(Clone)]
struct FlowInformant(Rc<Informant>);

impl FlowInformant {
    unsafe fn copied(worker: *const RawWorker) -> Option<Self> {
        NonNull::new(worker.cast_mut())
            .and_then(|worker| {
                NonNull::new(unsafe { crustacean_inspection_worker_copy(worker.as_ptr()) })
            })
            .map(|worker| Self(Rc::new(Informant(worker))))
    }

    unsafe fn present(worker: *const RawWorker) -> Self {
        unsafe { Self::copied(worker) }.expect("a worker is given")
    }

    unsafe fn sought(workers: &Items<*const RawWorker>) -> Vec<Option<Self>> {
        let workers = unsafe { workers.as_slice() };
        workers
            .iter()
            .map(|worker| unsafe { Self::copied(*worker) })
            .collect()
    }

    unsafe fn all(workers: &Items<*const RawWorker>) -> Vec<Self> {
        unsafe { Self::sought(workers) }
            .into_iter()
            .flatten()
            .collect()
    }
}

struct Inquiry(NonNull<RawInquiry>);

impl Inquiry {
    fn given(raw: *mut RawInquiry) -> Option<Self> {
        NonNull::new(raw).map(Self)
    }

    fn present(raw: *mut RawInquiry) -> Self {
        Self::given(raw).expect("an inquiry is given")
    }

    fn start<T: Coded + 'static>(&self) -> Operation<T> {
        told(unsafe { crustacean_inquiry_start(self.0.as_ptr()) })
    }
}

impl Drop for Inquiry {
    fn drop(&mut self) {
        unsafe { crustacean_inquiry_drop(self.0.as_ptr()) };
    }
}

pub fn told<T: Coded + 'static>(operation: *mut RawOperation) -> Operation<T> {
    fetched(operation)
        .map(|told| told.and_then(|told| T::decoded(told.into())))
        .boxed_local()
}

pub fn telling<T: Coded>(told: T) -> Bytes {
    told.encoded().into()
}

#[derive(Clone)]
struct FlowCorrespondent {
    notebook: FlowNotebook,
    raw: RawCorrespondence,
}

impl From<RawCorrespondence> for FlowCorrespondent {
    fn from(raw: RawCorrespondence) -> Self {
        Self {
            notebook: raw.notebook.into(),
            raw,
        }
    }
}

impl Hosted for FlowCorrespondent {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        self.notebook.host()
    }
}

impl Notebook for FlowCorrespondent {
    fn note(&self, name: &str, description: &str) {
        self.notebook.note(name, description);
    }

    fn lacks(&self, reason: &str) {
        self.notebook.lacks(reason);
    }

    fn explain(&self, fault: &Fault) -> String {
        self.notebook.explain(fault)
    }
}

impl Correspondent for FlowCorrespondent {
    type Worker = FlowInformant;

    fn ask(&self, FlowInformant(worker): &FlowInformant, event: &[u8]) -> Operation<Fields> {
        told(unsafe { crustacean_inspection_ask(worker.0.as_ptr(), event.into()) })
    }
}

impl Ledger for FlowCorrespondent {
    fn record(&self, figure: i32) {
        unsafe { self.raw.figure.write(figure) };
    }
}

impl Overview for FlowCorrespondent {
    fn overlay(&self, overlay: Overlay, section: &Object) {
        let section = Section::from(section.body()).encoded();
        let overlaid = self.raw.overlays[overlay as usize];
        unsafe { crustacean_inspection_overlay(overlaid, section.as_slice().into()) };
    }
}

impl Archivist for FlowCorrespondent {
    fn find_mutation_log(&self) -> Operation<Bytes> {
        fetched(unsafe { crustacean_inspection_mutation_log() })
            .map_ok(Bytes::from)
            .boxed_local()
    }

    fn span_of_log(&self, url: &Bytes) -> Operation<LogSpan> {
        told(unsafe { crustacean_inspection_log_span(url[..].into()) })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_events(
    correspondence: RawCorrespondence,
    workers: Items<*const RawWorker>,
    event: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let event = unsafe { event.as_slice() };
    let workers = unsafe { FlowInformant::all(&workers) };
    let event = String::from_utf8_lossy(event).into_owned();
    let events = latest_from_all(FlowCorrespondent::from(correspondence), workers, event);
    completion.run(events.map_ok(telling))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_dossiers(
    correspondence: RawCorrespondence,
    subjects: Items<RawSubject>,
    office: Office,
    completion: RawCompletion,
) -> u64 {
    let subjects = unsafe { subjects.as_slice() }
        .iter()
        .map(|RawSubject { worker, id }| Subject {
            worker: unsafe { FlowInformant::present(*worker) },
            id: String::from_utf8_lossy(unsafe { id.as_slice() }).into_owned(),
        })
        .collect();
    let dossiers = dossiers(FlowCorrespondent::from(correspondence), subjects, office);
    completion.run(dossiers.map_ok(telling))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_recovery(
    raw: *mut RawDatabase,
    correspondence: RawCorrespondence,
    controller: *const RawWorker,
    milestones: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let (database, controller) = unsafe { (database(raw), FlowInformant::present(controller)) };
    let milestones: Milestones = unsafe { asked(&milestones) };
    let correspondent = FlowCorrespondent::from(correspondence);
    let recovery = recovery(correspondent, database, controller, milestones);
    completion.run(recovery.map_ok(document))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_protocols(
    correspondence: RawCorrespondence,
    controller: *const RawWorker,
    completion: RawCompletion,
) -> u64 {
    let controller = unsafe { FlowInformant::present(controller) };
    let protocols = protocols(FlowCorrespondent::from(correspondence), controller);
    completion.run(protocols.map_ok(telling))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_data(
    correspondence: RawCorrespondence,
    distributor: *const RawWorker,
    expectation: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let distributor = unsafe { FlowInformant::present(distributor) };
    let expectation: Expectation = unsafe { asked(&expectation) };
    let data = data(
        FlowCorrespondent::from(correspondence),
        distributor,
        expectation,
    );
    completion.run(data.map_ok(document))
}

#[repr(C)]
pub struct RawStaff {
    commit_proxies: Items<*const RawWorker>,
    grv_proxies: Items<*const RawWorker>,
    ratekeeper: *const RawWorker,
    versions_per_second: i64,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_workload(
    correspondence: RawCorrespondence,
    staff: RawStaff,
    storage: *mut RawInquiry,
    completion: RawCompletion,
) -> u64 {
    let storage = Inquiry::present(storage);
    let proxies = Proxies {
        commit: unsafe { FlowInformant::sought(&staff.commit_proxies) },
        grv: unsafe { FlowInformant::sought(&staff.grv_proxies) },
    };
    let paced = Paced {
        ratekeeper: unsafe { FlowInformant::present(staff.ratekeeper) },
        versions_per_second: staff.versions_per_second,
    };
    let correspondent = FlowCorrespondent::from(correspondence);
    let workload = workload(correspondent, proxies, paced, move || storage.start());
    completion.run(workload.map_ok(document))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_page_cache(
    notebook: RawNotebook,
    storage: *mut RawInquiry,
    logs: *mut RawInquiry,
    completion: RawCompletion,
) -> u64 {
    let [storage, logs] = [storage, logs].map(Inquiry::present);
    let page_cache = page_cache(
        FlowNotebook::from(notebook),
        move || storage.start(),
        move || logs.start(),
    );
    completion.run(page_cache.map_ok(document))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_granules(
    correspondence: RawCorrespondence,
    manager: *const RawWorker,
    workers: Items<*const RawWorker>,
    completion: RawCompletion,
) -> u64 {
    let staff = Granules {
        manager: unsafe { FlowInformant::copied(manager) },
        workers: unsafe { FlowInformant::all(&workers) },
    };
    let granules = granules(FlowCorrespondent::from(correspondence), staff);
    completion.run(granules.map_ok(document))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_restoration(
    notebook: RawNotebook,
    state: *mut RawInquiry,
    completion: RawCompletion,
) -> u64 {
    let state = Inquiry::present(state).start();
    let restoration = restoration(FlowNotebook::from(notebook), state);
    completion.run(restoration.map_ok(document))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_keeper(
    examination: *mut RawInquiry,
    patience: f64,
    completion: RawCompletion,
) -> u64 {
    let examination = Inquiry::given(examination).map(|examination| examination.start());
    let health = health(FlowHost { id: [0; 2] }, patience, examination);
    completion.run(health.map_ok(telling))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_rounds(
    raw: *mut RawDatabase,
    notebook: RawNotebook,
    primary: Items<u8>,
    remote: Items<u8>,
    urgency: Urgency,
    span: Span,
    motions: *mut RawInquiry,
    completion: RawCompletion,
) -> u64 {
    let (database, keys) = unsafe { (database(raw), [primary.to_bytes(), remote.to_bytes()]) };
    let scope = Scope {
        keys,
        urgency,
        span,
    };
    let ask = Inquiry::given(motions).map(|motions| move || motions.start());
    let rounds = rounds(FlowNotebook::from(notebook), database, scope, ask);
    completion.run(rounds.map_ok(present))
}

fn present(rounds: Option<Rounds>) -> FlowResult {
    rounds.map_or_else(
        || document(Object::default()),
        |Rounds { wiggles, motions }| {
            let Wiggles { primary, remote } = &wiggles;
            FlowResult(unsafe {
                crustacean_inspection_rounds(primary.into(), remote.into(), motions.into())
            })
        },
    )
}
