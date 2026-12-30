use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    rc::Rc,
    time::Instant,
};

use crustacean_backup::database::Transaction;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_encryption::json::{Json, Member, Spelling};
use crustacean_inspection::{
    activity::{Overlay, Overview},
    cluster::Ledger,
    correspondence::Correspondent,
    layers::{Librarian, Presentation},
    notebook::Notebook,
    probes::Prober,
    settings::Regions,
};
use crustacean_native_database::transaction::NativeTransaction;
use crustacean_native_network::{
    service::{Place, Remote},
    station::NativeNetwork,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_status::{
    json::{Array, Object},
    layers::{Horizon, Tree, Value},
    reading::{Field, Fields},
};
use crustacean_wire::{
    domain::Flag,
    interface::worker::{EventFields, EventLogRequest},
    uid::Uid,
};
use futures::{FutureExt, TryFutureExt, future::ready};

use crate::voice::Voice;

const TIMEOUT: i32 = 500;
const SELF_CONFLICT: &[u8] = b"\xff/SC/";
const UNREACHABLE: Fault =
    Fault::genuine(crustacean_core::error::ErrorCode::REQUEST_MAYBE_DELIVERED);
pub const LAST_ERROR: &str = "";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Service {
    #[default]
    Available,
    Unavailable,
}

pub type Informant = Option<Place>;

struct Desk {
    voice: Voice,
    network: NativeNetwork,
    messages: RefCell<Array>,
    reasons: RefCell<BTreeSet<String>>,
    overlays: RefCell<[Object; 3]>,
    service: Cell<Service>,
    regions: Cell<i32>,
    horizon: Cell<u64>,
    began: Instant,
}

#[derive(Clone)]
pub struct Clerk {
    desk: Rc<Desk>,
    figure: Rc<Cell<i32>>,
}

fn heard(told: EventFields) -> Fields {
    let fields = told.fields.into_iter();
    fields
        .map(|field| Field {
            name: field.name.into(),
            value: field.value.into(),
        })
        .collect()
}

fn leaf(json: Json) -> Value {
    match json {
        Json::Null => Value::Null,
        Json::Boolean(flag) => Value::Flag(flag),
        Json::Integer(number) => match (i64::try_from(number), u64::try_from(number)) {
            (Ok(number), _) => Value::Whole(number),
            (Err(_), Ok(number)) => Value::Unsigned(number),
            (Err(_), Err(_)) => Value::Real(number as f64),
        },
        Json::Real(number) => Value::Real(number),
        Json::Text(text) => Value::Text(text.into()),
        Json::Array(items) => Value::List(items.into_iter().map(leaf).collect()),
        Json::Object(members) => Value::Tree(tree(members)),
    }
}

fn tree(members: Vec<Member>) -> Tree {
    let members = members.into_iter();
    members
        .map(|member| (member.name.into(), leaf(member.value)))
        .collect()
}

pub fn planted(json: Json) -> Tree {
    leaf(json).into_tree().unwrap_or_default()
}

impl Clerk {
    pub fn new(voice: Voice, network: NativeNetwork) -> Self {
        Self {
            desk: Rc::new(Desk {
                voice,
                network,
                messages: RefCell::default(),
                reasons: RefCell::default(),
                overlays: RefCell::default(),
                service: Cell::default(),
                regions: Cell::new(-1),
                horizon: Cell::default(),
                began: Instant::now(),
            }),
            figure: Rc::default(),
        }
    }

    pub fn counting_from(&self, figure: i32) -> Self {
        Self {
            desk: self.desk.clone(),
            figure: Rc::new(Cell::new(figure)),
        }
    }

    pub fn figure(&self) -> i32 {
        self.figure.get()
    }

    pub fn service(&self) -> Service {
        self.desk.service.get()
    }

    pub fn regions(&self) -> i32 {
        self.desk.regions.get()
    }

    pub fn overlaid(&self, overlay: Overlay) -> Object {
        self.desk.overlays.borrow()[overlay as usize].clone()
    }

    pub fn add_message(&self, message: Object) {
        self.desk.messages.borrow_mut().push(message);
    }

    pub fn messages(&self) -> Array {
        self.desk.messages.borrow().clone()
    }

    pub fn reasons(&self) -> BTreeSet<String> {
        self.desk.reasons.borrow().clone()
    }
}

impl Hosted for Clerk {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.desk.voice
    }
}

impl Notebook for Clerk {
    fn note(&self, name: &str, description: &str) {
        self.add_message(Object::message(name, description));
    }

    fn lacks(&self, reason: &str) {
        self.desk.reasons.borrow_mut().insert(reason.to_owned());
    }

    fn explain(&self, fault: &Fault) -> String {
        fault.code.description().to_owned()
    }
}

impl Correspondent for Clerk {
    type Worker = Informant;

    fn ask(&self, worker: &Informant, event: &[u8]) -> Operation<Fields> {
        let wants_last_error = match event == LAST_ERROR.as_bytes() {
            true => Flag::On,
            false => Flag::Off,
        };
        let name = bytes::Bytes::copy_from_slice(event);
        let network = self.desk.network.clone();
        let asked = worker.map(|place| async move {
            let remote: Remote<EventLogRequest> = Remote::at(&network, place);
            let told = remote.attempt(|reply| EventLogRequest {
                wants_last_error,
                name,
                reply,
            });
            told.map_ok(heard).await
        });
        asked.map_or_else(
            || ready(Err(UNREACHABLE)).boxed_local(),
            FutureExt::boxed_local,
        )
    }
}

impl Ledger for Clerk {
    fn record(&self, figure: i32) {
        self.figure.set(figure);
    }
}

impl Overview for Clerk {
    fn overlay(&self, overlay: Overlay, section: &Object) {
        self.desk.overlays.borrow_mut()[overlay as usize].absorb(section);
    }
}

impl Regions for Clerk {
    fn count_replicated(&self, regions: usize) {
        self.desk.regions.set(regions as i32);
    }
}

impl Prober for Clerk {
    type Transaction = NativeTransaction;

    fn stopwatch(&self) -> f64 {
        self.desk.began.elapsed().as_secs_f64()
    }

    fn adopt_version(&self, source: &NativeTransaction, target: &NativeTransaction) {
        let version = source.attempt().known_version();
        target.attempt().start_at(version);
    }

    fn conflict_with_itself(&self, transaction: &NativeTransaction) {
        let key = [SELF_CONFLICT, &Uid::random().to_bytes()].concat();
        let own = KeyRange::single(key.into());
        let guarded = transaction
            .guard_reads(&own)
            .and_then(|()| transaction.guard_writes(&own));
        guarded.unwrap_or_default();
    }

    fn call_unavailable(&self) {
        self.desk.service.set(Service::Unavailable);
    }
}

impl Librarian for Clerk {
    type Transaction = NativeTransaction;
    type Report = Object;

    fn limit(&self, transaction: &NativeTransaction, milliseconds: i64) -> Result<(), Fault> {
        transaction.option(TIMEOUT, Some(&milliseconds.to_le_bytes()))
    }

    fn horizon(&self) -> Horizon {
        Horizon(self.desk.horizon.get())
    }

    fn set_horizon(&self, version: Version) {
        self.desk.horizon.set(version.0.cast_unsigned());
    }

    fn parse(&self, text: &[u8]) -> Option<Tree> {
        let read = Json::read(text, Spelling::Characters).ok()?;
        leaf(read).into_tree()
    }

    fn present(&self, tree: Tree) -> Presentation<Object> {
        let report = Object::from(&tree);
        let length = report.to_text().len() as i32;
        Presentation { report, length }
    }
}
