use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log_cursor::{cursor::Shared, network::Identity, reader::Protocol};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    promise::Promise,
    trigger::Watched,
};
use crustacean_storage_server::{
    clock::{Clock, Pace as ClockPace, Place},
    intake::Brake,
    pace::{Admission, LagLimits, QueueLimits, Verdict},
    tag_pops::{Pop, Reach, Tenure},
};
use crustacean_tenancy::entry::Latch;
use crustacean_wire::uid::Uid;
use futures::FutureExt;

use crate::log::keeper::Sheet;

use super::{
    archive::Facts,
    banding::Banding,
    keeper::boundaries,
    ledger::Count,
    rows,
    state::State,
    tagging::Tagging,
    territory::Reeve,
    turnstile::Turnstile,
    vault::{Change, Destination},
};

const READERS: usize = 70;
const PATIENCE: f64 = 1.0;
const ADMISSION: Admission = Admission {
    strained_below: 0.25,
    least_chance: 0.1,
};
const LAG: LagLimits = LagLimits {
    soft: 250_000_000,
    hard: 2_000_000_000,
};
const QUEUE: QueueLimits = QueueLimits {
    target: 1_000_000_000,
    spring: 100_000_000,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Skip {
    pub at: Version,
    pub versions: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pace {
    Following,
    Behind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Traffic {
    Flowing,
    Quiet,
}

pub struct Reading {
    pub cursor: RefCell<Option<Shared<Sheet>>>,
    pub protocol: Cell<Protocol>,
    pub source: Cell<Option<Identity>>,
    pub brake: Cell<Brake>,
    pub pace: Cell<Pace>,
    pub lag: Cell<i64>,
    pub last_update: Cell<f64>,
    pub traffic: Watched<Traffic>,
    pub skips: RefCell<VecDeque<Skip>>,
    pub tag: Cell<Option<Tag>>,
    pub held: RefCell<Vec<Tenure>>,
    pub every: RefCell<Vec<Tenure>>,
    pub every_tag_after: Cell<Version>,
    pub primary: Cell<Locality>,
    pub accepting: Promise<()>,
    pub registered: Promise<()>,
}

impl Reading {
    pub fn recollect(&self, facts: &Facts) {
        let protocol = facts.log_protocol.unwrap_or_default();
        self.protocol.set(Protocol(protocol as u64));
        let primary = facts.primary_locality.map(Locality);
        primary
            .into_iter()
            .for_each(|primary| self.primary.set(primary));
    }

    pub fn adopt_tag(&self, tag: Tag, held: Vec<Tenure>) {
        self.tag.set(Some(tag));
        self.every.replace(held.clone());
        self.held.replace(held);
    }

    pub fn popped(&self, version: Version, reach: Reach) -> Vec<Tag> {
        let current = self.tag.get();
        let popped = current.map(|current| {
            let pop = Pop {
                version,
                reach,
                every_tag_after: self.every_tag_after.get(),
            };
            pop.over(&self.held.borrow(), &self.every.borrow(), current)
        });
        popped.map_or_else(Vec::new, |popped| {
            self.held.borrow_mut().truncate(popped.held);
            self.every_tag_after.set(popped.every_tag_after);
            popped.tags
        })
    }
}

impl Default for Reading {
    fn default() -> Self {
        Self {
            cursor: RefCell::default(),
            protocol: Cell::default(),
            source: Cell::default(),
            brake: Cell::new(Brake {
                input: 0,
                durable: Version(0),
            }),
            pace: Cell::new(Pace::Following),
            lag: Cell::default(),
            last_update: Cell::default(),
            traffic: Watched::new(Traffic::Flowing),
            skips: RefCell::default(),
            tag: Cell::default(),
            held: RefCell::default(),
            every: RefCell::default(),
            every_tag_after: Cell::new(Version::LAST),
            primary: Cell::new(Locality::SPECIAL),
            accepting: Promise::default(),
            registered: Promise::default(),
        }
    }
}

pub struct Serving {
    pub turnstile: Rc<Turnstile>,
    pub reported_rate: Cell<f64>,
    pub most_queued: Cell<i64>,
    pub version_pace: Cell<Pace>,
}

impl Default for Serving {
    fn default() -> Self {
        Self {
            turnstile: Turnstile::new(READERS),
            reported_rate: Cell::new(1.0),
            most_queued: Cell::default(),
            version_pace: Cell::new(Pace::Following),
        }
    }
}

pub struct Server<H: Host> {
    pub id: Uid,
    pub state: Rc<State<H>>,
    pub reeve: Reeve<H>,
    pub reading: Reading,
    pub serving: Serving,
    pub tagging: Tagging<H>,
    pub banding: Rc<Banding>,
    pub boundaries: Rc<[u8]>,
}

impl<H: Host> Clock for Server<H> {
    type Host = H;
    type Span = ();

    fn host(&self) -> &H {
        &self.state.host
    }

    fn server(&self) -> [u64; 2] {
        [self.id.first, self.id.second]
    }

    fn newest(&self) -> Version {
        self.state.versions.current.get()
    }

    fn oldest(&self) -> Version {
        self.state.versions.oldest.get()
    }

    fn pace(&self) -> ClockPace {
        let paces = [self.reading.pace.get(), self.serving.version_pace.get()];
        match paces.contains(&Pace::Behind) {
            true => ClockPace::Behind,
            false => ClockPace::Current,
        }
    }

    fn patience(&self) -> f64 {
        PATIENCE
    }

    fn reaching(&self, version: Version) -> Operation<()> {
        let current = &self.state.versions.current;
        current.at_least(version).boxed_local()
    }

    fn span(&self, _: Place, _: Option<&()>) {}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    Usual,
    DespiteLocks,
}

impl<H: Host> Server<H> {
    pub fn new(id: Uid, reeve: Reeve<H>) -> Rc<Self> {
        let state = reeve.state.clone();
        let tagging = Tagging::new(state.host.clone());
        Rc::new(Self {
            id,
            state,
            reeve,
            reading: Reading::default(),
            serving: Serving::default(),
            tagging,
            banding: Rc::default(),
            boundaries: boundaries(id),
        })
    }

    pub fn unsupported(&self, what: &'static str) -> Fault {
        let event = Event::new(Severity::Error, c"UnsupportedStorageRequest");
        self.state.host.report(event.detail(c"Request", what));
        Fault::genuine(ErrorCode::UNSUPPORTED_OPERATION)
    }

    pub fn rate(&self) -> f64 {
        let versions = &self.state.versions;
        let lag = versions.current.get().0 - versions.durable.get().0;
        let reported = self.serving.reported_rate.get();
        let rate = LAG.reported_rate(&self.state.host, reported, lag);
        self.serving.reported_rate.set(rate);
        rate
    }

    pub fn penalty(&self) -> f64 {
        QUEUE.penalty(self.state.vault.memory.queued(), self.rate())
    }

    pub fn judge_read(&self) -> Verdict {
        let verdict = ADMISSION.judge(&self.state.host, self.rate());
        match verdict {
            Verdict::Refuse => self.state.vault.ledger.count(Count::ReadsRejected),
            Verdict::Serve => {}
        }
        verdict
    }

    pub fn admit_tenant(
        &self,
        tenant: Option<i64>,
        version: Version,
        access: Access,
    ) -> Result<(), Fault> {
        let tenants = &self.state.tenants;
        let latch = tenant.map(|tenant| tenants.latch(tenant, version));
        match (latch, access) {
            (Some(None), _) => {
                let missing = Event::new(Severity::Warning, c"StorageTenantNotFound")
                    .detail(c"Tenant", tenant.unwrap_or_default());
                self.state.host.report(missing);
                Err(Fault::genuine(ErrorCode::TENANT_NOT_FOUND))
            }
            (Some(Some(Latch::Locked)), Access::Usual) => {
                Err(Fault::genuine(ErrorCode::TENANT_LOCKED))
            }
            (None | Some(Some(_)), _) => Ok(()),
        }
    }

    pub fn follow_protocol(&self, version: Version, protocol: Protocol) {
        self.reading.protocol.set(protocol);
        let row = Change::Set {
            key: Bytes::from_static(rows::LOG_PROTOCOL),
            value: Bytes::copy_from_slice(&protocol.0.to_le_bytes()),
        };
        self.state.vault.put(Destination::Journal(version), &row);
    }

    pub fn follow_source(&self, source: Option<Identity>) {
        if self.reading.source.replace(source) != source {
            let name = source.map_or("unknown".to_owned(), |Identity([first, second])| {
                Uid { first, second }.to_string()
            });
            self.state.host.report(
                Event::info(c"StorageServerSourceTLogID")
                    .detail(c"SourceTLogID", name)
                    .tracked(format!("{}/StorageServerSourceTLogID", self.id)),
            );
        }
    }
}
