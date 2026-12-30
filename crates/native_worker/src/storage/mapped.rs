use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{Dialect, Isolation, Selection, Transaction};
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    mapper::Shape,
    protocol::{Continuation, Row},
    selector::KeySelector,
    version::Version,
};
use crustacean_native_database::{
    database::NativeDatabase, tenant::NativeTenant, transaction::NativeTransaction,
};
use crustacean_read_your_writes::page::{Page, Rest};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_storage::table::Extent;
use crustacean_storage_server::visit::Whereabouts;
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::RangeResult,
        storage::{
            GetKeyValuesReply, GetKeyValuesRequest, GetMappedKeyValuesReply,
            GetMappedKeyValuesRequest, GetValueReply, GetValueRequest, Mapped, MappedRange,
            MappedRow, MappedValue,
        },
    },
    reply::ReplyPromise,
};
use futures::{FutureExt, channel::oneshot};

use super::{
    ledger::{Count, Latency, Ledger},
    reads::{Answer, Once, Platter, Question},
    server::Server,
};

const QUICK_ROWS: i32 = 2_000;
const QUICK_BYTES: i32 = 10_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Entrance {
    Everyone,
    TenantsOnly,
}

#[derive(Clone)]
pub struct Sources {
    pub database: NativeDatabase,
    pub entrance: Entrance,
}

struct Lookup {
    since: f64,
    key: Bytes,
    mapped: Mapped,
}

pub struct Assembly {
    sources: Sources,
    request: GetMappedKeyValuesRequest,
    version: Cell<Version>,
    index: RefCell<Vec<Row>>,
    lookups: RefCell<Vec<Option<Lookup>>>,
    rows: RefCell<Vec<MappedRow>>,
    more: Cell<Continuation>,
    reply: Once<GetMappedKeyValuesReply>,
}

fn nothing_found() -> RangeResult {
    RangeResult {
        rows: Vec::new(),
        more: Continuation::Exhausted,
        read_through: None,
        read_to_begin: Flag::Off,
        read_through_end: Flag::Off,
    }
}

fn flag(is_on: bool) -> Flag {
    match is_on {
        true => Flag::On,
        false => Flag::Off,
    }
}

fn found_elsewhere(page: Page) -> RangeResult {
    RangeResult {
        rows: page.rows.iter().cloned().collect(),
        more: match page.rest {
            Rest::More => Continuation::More,
            Rest::Nothing => Continuation::Exhausted,
        },
        read_through: page.through,
        read_to_begin: flag(page.extremes.begin),
        read_through_end: flag(page.extremes.end),
    }
}

fn followers(prefix: &Bytes) -> Result<KeyRange, Fault> {
    match prefix.iter().any(|byte| *byte != 0xff) {
        true => Ok(KeyRange::starting_with(prefix.clone())),
        false => Err(Fault::genuine(ErrorCode::MAPPER_BAD_RANGE_DESCRIPTOR)),
    }
}

impl Lookup {
    fn new(since: f64, shape: Shape, key: Bytes) -> Result<Self, Fault> {
        let mapped = match shape {
            Shape::Point => Mapped::Value(MappedValue {
                key: key.clone(),
                result: None,
            }),
            Shape::Range => {
                let range = followers(&key)?;
                Mapped::Range(MappedRange {
                    begin: KeySelector::first_at_or_after(range.begin().clone()),
                    end: KeySelector::first_at_or_after(range.end().clone()),
                    result: nothing_found(),
                })
            }
        };
        Ok(Self { since, key, mapped })
    }

    fn bytes(&self) -> usize {
        match &self.mapped {
            Mapped::Value(MappedValue { key, result }) => {
                key.len() + result.as_ref().map_or(0, Bytes::len)
            }
            Mapped::Range(MappedRange { result, .. }) => result.rows.iter().map(Row::weight).sum(),
        }
    }
}

impl Assembly {
    pub fn new(
        sources: Sources,
        request: GetMappedKeyValuesRequest,
        reply: Once<GetMappedKeyValuesReply>,
    ) -> Rc<Self> {
        Rc::new(Self {
            sources,
            request,
            version: Cell::new(Version::NONE),
            index: RefCell::default(),
            lookups: RefCell::default(),
            rows: RefCell::default(),
            more: Cell::new(Continuation::Exhausted),
            reply,
        })
    }

    pub fn entrance(&self) -> Entrance {
        self.sources.entrance
    }

    pub fn mapper(&self) -> Bytes {
        self.request.mapper.clone()
    }

    pub fn receive(&self, tray: &Platter, parallel: usize) {
        self.version.set(tray.version());
        self.index.replace(tray.every().to_vec());
        let places = parallel.min(tray.every().len());
        self.lookups.replace((0..places).map(|_| None).collect());
    }

    pub fn begin(&self, since: f64, place: usize, shape: Shape, key: &Bytes) -> Result<(), Fault> {
        let lookup = Lookup::new(since, shape, key.clone())?;
        self.lookups.borrow_mut()[place] = Some(lookup);
        Ok(())
    }

    fn sought<T>(&self, place: usize, seen: impl FnOnce(&Lookup) -> T) -> Option<T> {
        self.lookups.borrow()[place].as_ref().map(seen)
    }

    pub fn point(&self, place: usize) -> Option<Bytes> {
        let point = self.sought(place, |lookup| match lookup.mapped {
            Mapped::Value(_) => Some(lookup.key.clone()),
            Mapped::Range(_) => None,
        });
        point.flatten()
    }

    fn keep<H: Host>(
        &self,
        server: &Server<H>,
        place: usize,
        latency: Latency,
        found: impl FnOnce(&mut Mapped),
    ) {
        if let Some(lookup) = &mut self.lookups.borrow_mut()[place] {
            found(&mut lookup.mapped);
            let seconds = server.state.host.timer() - lookup.since;
            server.state.vault.ledger.took(latency, seconds);
        }
    }

    fn keep_value<H: Host>(
        &self,
        server: &Server<H>,
        place: usize,
        latency: Latency,
        value: Option<Bytes>,
    ) {
        self.keep(server, place, latency, |mapped| {
            if let Mapped::Value(mapped) = mapped {
                mapped.result = value;
            }
        });
    }

    fn keep_range<H: Host>(
        &self,
        server: &Server<H>,
        place: usize,
        latency: Latency,
        found: RangeResult,
    ) {
        self.keep(server, place, latency, |mapped| {
            if let Mapped::Range(mapped) = mapped {
                mapped.result = found;
            }
        });
    }

    fn value_request<H: Host>(&self, server: &Server<H>, key: Bytes) -> GetValueRequest {
        let asked = self.request.clone();
        GetValueRequest {
            key,
            version: self.version.get(),
            tags: asked.tags,
            reply: ReplyPromise::to(server.id),
            span: asked.span,
            tenant: asked.tenant,
            options: asked.options,
            commit_versions: asked.commit_versions,
        }
    }

    fn range_request<H: Host>(&self, server: &Server<H>, range: &KeyRange) -> GetKeyValuesRequest {
        let asked = self.request.clone();
        GetKeyValuesRequest {
            begin: KeySelector::first_at_or_after(range.begin().clone()),
            end: KeySelector::first_at_or_after(range.end().clone()),
            version: self.version.get(),
            limit: QUICK_ROWS,
            byte_limit: QUICK_BYTES,
            tags: asked.tags,
            reply: ReplyPromise::to(server.id),
            span: asked.span,
            tenant: asked.tenant,
            options: asked.options,
            commit_versions: asked.commit_versions,
        }
    }

    pub fn ask_here<H: Host>(
        self: &Rc<Self>,
        server: &Rc<Server<H>>,
        place: usize,
    ) -> Operation<Whereabouts> {
        let key = self.sought(place, |lookup| lookup.key.clone());
        let (assembly, server) = (self.clone(), server.clone());
        async move {
            match (key, assembly.point(place)) {
                (_, Some(key)) => assembly.value_here(&server, place, key).await,
                (Some(prefix), None) => assembly.range_here(&server, place, &prefix).await,
                (None, None) => Ok(Whereabouts::Elsewhere),
            }
        }
        .boxed_local()
    }

    async fn value_here<H: Host>(
        &self,
        server: &Rc<Server<H>>,
        place: usize,
        key: Bytes,
    ) -> Result<Whereabouts, Fault> {
        let (told, answer) = oneshot::channel::<GetValueReply>();
        server.look_up(Question {
            request: self.value_request(server, key),
            reply: Box::new(move |reply| drop(told.send(reply))),
        });
        let found = answer.await.ok().filter(|reply| reply.error.is_none());
        Ok(match found {
            Some(reply) => {
                count(server, Count::QuickGetValueHit);
                self.keep_value(server, place, Latency::MappedRangeLocal, reply.value);
                Whereabouts::Here
            }
            None => Whereabouts::Elsewhere,
        })
    }

    async fn range_here<H: Host>(
        &self,
        server: &Rc<Server<H>>,
        place: usize,
        prefix: &Bytes,
    ) -> Result<Whereabouts, Fault> {
        let (told, answer) = oneshot::channel::<GetKeyValuesReply>();
        server.look_through(Question {
            request: self.range_request(server, &followers(prefix)?),
            reply: Box::new(move |reply| drop(told.send(reply))),
        });
        let found = answer.await.ok().filter(|reply| reply.error.is_none());
        Ok(match found {
            Some(reply) => {
                count(server, Count::QuickGetKeyValuesHit);
                let found = RangeResult {
                    rows: reply.rows.0,
                    more: reply.more,
                    ..nothing_found()
                };
                self.keep_range(server, place, Latency::MappedRangeLocal, found);
                Whereabouts::Here
            }
            None => Whereabouts::Elsewhere,
        })
    }

    fn transaction(&self) -> Result<NativeTransaction, Fault> {
        let database = &self.sources.database;
        let tenant = self.request.tenant.id;
        let tenant = (tenant >= 0).then(|| NativeTenant::known(database, tenant));
        let transaction = NativeTransaction::begin_in(database, Dialect::Native, tenant);
        transaction.attempt().set_version(self.version.get())?;
        Ok(transaction)
    }

    pub fn ask_elsewhere<H: Host>(
        self: &Rc<Self>,
        server: &Rc<Server<H>>,
        place: usize,
    ) -> Operation<()> {
        let point = self.point(place);
        count(
            server,
            match point {
                Some(_) => Count::QuickGetValueMiss,
                None => Count::QuickGetKeyValuesMiss,
            },
        );
        let prefix = self.sought(place, |lookup| lookup.key.clone());
        let (assembly, server) = (self.clone(), server.clone());
        async move {
            let transaction = assembly.transaction()?;
            let latency = Latency::MappedRangeRemote;
            match point {
                Some(key) => {
                    let value = transaction.glance(&key).await?;
                    assembly.keep_value(&server, place, latency, value);
                }
                None => {
                    let selection = Selection {
                        isolation: Isolation::Snapshot,
                        ..Selection::from(&followers(&prefix.unwrap_or_default())?)
                    };
                    let page = transaction.page(&selection).await?;
                    assembly.keep_range(&server, place, latency, found_elsewhere(page));
                }
            }
            Ok(())
        }
        .boxed_local()
    }

    pub fn take(&self, place: usize, row: usize) -> i32 {
        let indexed = self.index.borrow()[row].clone();
        let lookup = self.lookups.borrow_mut()[place]
            .take()
            .expect("a finished lookup is taken once");
        let bytes = indexed.weight() + lookup.bytes();
        let mapped = MappedRow {
            row: match lookup.mapped {
                Mapped::Value(_) => Row {
                    key: Bytes::new(),
                    value: Bytes::new(),
                },
                Mapped::Range(_) => indexed,
            },
            mapped: lookup.mapped,
        };
        self.rows.borrow_mut().push(mapped);
        bytes as i32
    }

    pub fn conclude(&self, taken: usize, extent: Extent) {
        let index = self.index.borrow();
        let mut rows = self.rows.borrow_mut();
        [Some(0), taken.checked_sub(1)]
            .into_iter()
            .flatten()
            .filter(|place| *place < taken)
            .for_each(|place| rows[place].row = index[place].clone());
        self.more.set(match extent {
            Extent::Limited => Continuation::More,
            Extent::Exhausted => Continuation::Exhausted,
        });
    }

    pub fn answer(&self, penalty: f64) {
        self.give(self.version.get(), penalty);
    }

    pub fn answer_empty(&self, version: Version, penalty: f64) {
        self.give(version, penalty);
    }

    fn give(&self, version: Version, penalty: f64) {
        let reply = GetMappedKeyValuesReply {
            penalty,
            error: None,
            rows: self.rows.take(),
            version,
            more: self.more.get(),
            cached: Flag::Off,
        };
        self.reply.give(reply, penalty);
    }
}

impl Answer for Rc<Assembly> {
    fn refuse(&self, code: ErrorCode, penalty: f64) {
        self.reply.refuse(code, penalty);
    }
}

fn count<H: Host>(server: &Server<H>, count: Count) {
    let ledger: &Ledger<H> = &server.state.vault.ledger;
    ledger.count(count);
}
