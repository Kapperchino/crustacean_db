use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    ffi::CStr,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::prefixed, version::Version};
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    promise::Promise,
    trigger::Trigger,
};
use crustacean_storage_server::{
    choice::choose,
    clock::admit_any_age,
    pace::Verdict,
    replies::Audience,
    watches::{
        Claim, Desk, Registry, Signal, Subject, Traffic as Quiet, Waiter, Watcher, serve, wait,
        watch,
    },
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::{ReadOptions, SpanContext, TenantInfo, VersionVector},
        storage::{GetValueReply, GetValueRequest, WatchValueReply, WatchValueRequest},
    },
    reply::ReplyPromise,
};
use futures::{FutureExt, future::ready};

use super::{
    alarms::Alarm,
    ledger::Count,
    reads::Question,
    server::{Access, Server, Traffic},
    tenants::tenant_key,
};

const NORMAL: i32 = 3;
const PATIENCE: f64 = 30.0;
const QUIET_PATIENCE: f64 = 20.0;
const MOST_BYTES: i64 = 100_000_000;
const NO_SPAN: SpanContext = SpanContext {
    trace: crustacean_wire::uid::Uid {
        first: 0,
        second: 0,
    },
    span: 0,
    flags: 0,
};

pub type Reply = Box<dyn FnOnce(Result<WatchValueReply, ErrorCode>)>;

pub struct Call {
    pub request: WatchValueRequest,
    pub reply: Reply,
}

#[derive(Default)]
pub struct Fired {
    version: Promise<Version>,
    task: RefCell<Option<Eventual<()>>>,
}

impl Signal for Fired {
    fn is_settled(&self) -> bool {
        self.version.is_settled()
    }

    fn fire(&self, version: Version) {
        self.version.settle(Ok(version));
    }

    fn cancel(&self) {
        drop(self.task.take());
        let cancelled = Fault::genuine(ErrorCode::WATCH_CANCELLED);
        self.version.settle(Err(cancelled));
    }
}

pub struct Hall<H: Host> {
    server: Rc<Server<H>>,
    registry: Registry<Fired>,
    waiting: RefCell<VecDeque<Call>>,
    arrived: Trigger,
    watches: Cell<i64>,
    bytes: Cell<i64>,
}

impl<H: Host> Hall<H> {
    pub fn open(server: &Rc<Server<H>>) -> Rc<Self> {
        let hall = Rc::new(Self {
            server: server.clone(),
            registry: Registry::default(),
            waiting: RefCell::default(),
            arrived: Trigger::default(),
            watches: Cell::default(),
            bytes: Cell::default(),
        });
        let desk = Attendant {
            hall: hall.clone(),
            call: RefCell::default(),
            found: Rc::default(),
        };
        let crew = &server.state.crew;
        crew.rely_on(async { serve(desk).await.map(|never| match never {}) });
        hall
    }

    pub fn watches(&self) -> i64 {
        self.watches.get()
    }

    pub fn bytes(&self) -> i64 {
        self.bytes.get()
    }

    pub fn ask(self: &Rc<Self>, call: Call) {
        match self.server.judge_read() {
            Verdict::Refuse => (call.reply)(Err(ErrorCode::SERVER_OVERLOADED)),
            Verdict::Serve => {
                let hall = self.clone();
                let crew = &self.server.state.crew;
                crew.rely_on(async move { hall.admit(call).await });
            }
        }
    }

    async fn admit(&self, call: Call) -> Result<(), Fault> {
        let tenant = known_tenant(&call.request.tenant);
        let admitted = admit_any_age(&*self.server, call.request.version).await;
        let entered = admitted.and_then(|_| {
            self.server
                .admit_tenant(tenant, Version::LAST, Access::Usual)
        });
        match entered {
            Ok(()) => {
                let prefix = tenant.map(|tenant| Bytes::copy_from_slice(&tenant_key(tenant)));
                let key = prefixed(&prefix.unwrap_or_default(), &call.request.key);
                let request = WatchValueRequest {
                    key,
                    ..call.request
                };
                let call = Call { request, ..call };
                self.waiting.borrow_mut().push_back(call);
                self.arrived.fire();
                Ok(())
            }
            Err(fault) => match Audience::from(fault.code) {
                Audience::Client => {
                    (call.reply)(Err(fault.code));
                    Ok(())
                }
                Audience::Server => Err(fault),
            },
        }
    }

    fn lacks(&self, tenant: i64) -> bool {
        let tenants = &self.server.state.tenants;
        tenants.latch(tenant, Version::LAST).is_none()
    }

    fn read(&self, key: &Bytes, version: Version) -> Operation<GetValueReply> {
        let answer = Promise::default();
        let answered = answer.promised();
        let request = GetValueRequest {
            key: key.clone(),
            version,
            tags: None,
            reply: ReplyPromise::to(self.server.id),
            span: NO_SPAN,
            tenant: TenantInfo {
                id: -1,
                token: None,
            },
            options: Some(ReadOptions {
                kind: NORMAL,
                cache_result: Flag::On,
                debug_id: None,
                consistency_check_start: None,
                lock_aware: Flag::On,
            }),
            commit_versions: VersionVector::at(Version::NONE),
        };
        self.server.look_up(Question {
            request,
            reply: Box::new(move |reply| answer.settle(Ok(Rc::new(reply)))),
        });
        async move {
            let reply: Rc<GetValueReply> = answered.await?;
            match reply.error {
                Some(code) => Err(Fault::genuine(code)),
                None => Ok(GetValueReply::found(reply.value.clone())),
            }
        }
        .boxed_local()
    }
}

fn known_tenant(tenant: &TenantInfo) -> Option<i64> {
    (tenant.id >= 0).then_some(tenant.id)
}

struct Attendant<H: Host> {
    hall: Rc<Hall<H>>,
    call: RefCell<Option<Call>>,
    found: Rc<RefCell<Option<Bytes>>>,
}

impl<H: Host> Attendant<H> {
    fn reply(&self, outcome: Result<WatchValueReply, ErrorCode>) {
        if let Some(call) = self.call.take() {
            (call.reply)(outcome);
        }
    }
}

impl<H: Host> Drop for Attendant<H> {
    fn drop(&mut self) {
        self.hall.registry.clear();
    }
}

impl<H: Host> Desk for Attendant<H> {
    type Signal = Fired;

    fn registry(&self) -> &Registry<Fired> {
        &self.hall.registry
    }

    fn asked(&self) -> Operation<()> {
        let hall = self.hall.clone();
        async move {
            while hall.waiting.borrow().is_empty() {
                hall.arrived.next().await?;
            }
            Ok(())
        }
        .boxed_local()
    }

    fn claim(&self) -> Claim {
        let call = self.hall.waiting.borrow_mut().pop_front();
        let call = call.expect("a watch was asked for");
        let claim = Claim {
            subject: Subject {
                tenant: call.request.tenant.id,
                key: call.request.key.clone(),
            },
            value: call.request.value.clone(),
            version: call.request.version,
        };
        self.call.replace(Some(call));
        claim
    }

    fn enter(&self) {}

    fn signal(&self) -> Fired {
        Fired::default()
    }

    fn relabel(&self, _: &Fired) {}

    fn watch(&self, signal: &Fired) {
        let watched = self.call.borrow().as_ref().map(subject);
        let lookout = Lookout {
            hall: self.hall.clone(),
            subject: watched.expect("a watch was asked for"),
            change: RefCell::new(ready(Ok(())).boxed_local()),
            alarm: RefCell::default(),
            found: Rc::default(),
        };
        let version = signal.version.clone();
        let watching = Eventual::launch(async move {
            version.settle(watch(lookout).await);
            Ok(())
        });
        signal.task.replace(Some(watching));
    }

    fn wait(&self, signal: &Fired) {
        let guest = self.call.take().map(|call| Guest {
            hall: self.hall.clone(),
            subject: subject(&call),
            reply: RefCell::new(Some(call.reply)),
            fired: signal.version.clone(),
        });
        let crew = &self.hall.server.state.crew;
        guest
            .into_iter()
            .for_each(|guest| crew.rely_on(wait(guest)));
    }

    fn answer(&self, version: Version) {
        self.reply(Ok(reached(version)));
    }

    fn latest(&self) -> Version {
        self.hall.server.state.versions.current.get()
    }

    fn look(&self, _: Option<&Fired>, latest: Version) -> Operation<()> {
        let key = self.call.borrow().as_ref().map(|call| subject(call).key);
        let reading = self.hall.read(&key.unwrap_or_default(), latest);
        let found = self.found.clone();
        async move {
            found.replace(reading.await?.value);
            Ok(())
        }
        .boxed_local()
    }

    fn found(&self) -> Option<Bytes> {
        self.found.borrow().clone()
    }

    fn refuse(&self, fault: Fault) -> Result<(), Fault> {
        match Audience::from(fault.code) {
            Audience::Client => {
                self.reply(Err(fault.code));
                Ok(())
            }
            Audience::Server => Err(fault),
        }
    }
}

fn subject(call: &Call) -> Subject {
    Subject {
        tenant: call.request.tenant.id,
        key: call.request.key.clone(),
    }
}

fn reached(version: Version) -> WatchValueReply {
    WatchValueReply {
        version,
        cached: Flag::Off,
    }
}

struct Lookout<H: Host> {
    hall: Rc<Hall<H>>,
    subject: Subject,
    change: RefCell<Operation<()>>,
    alarm: RefCell<Option<Alarm>>,
    found: Rc<RefCell<Option<Bytes>>>,
}

impl<H: Host> Lookout<H> {
    fn also(&self, event: Operation<()>) {
        let change = self.change.replace(ready(Ok(())).boxed_local());
        drop(self.change.replace(choose([change, event]).boxed_local()));
    }
}

impl<H: Host> Watcher for Lookout<H> {
    type Host = H;
    type Signal = Fired;

    fn host(&self) -> &H {
        &self.hall.server.state.host
    }

    fn registry(&self) -> &Registry<Fired> {
        &self.hall.registry
    }

    fn subject(&self) -> &Subject {
        &self.subject
    }

    fn mark(&self, _: &'static CStr) {}

    fn admitted(&self, version: Version) -> Operation<()> {
        let server = self.hall.server.clone();
        async move { admit_any_age(&*server, version).await.map(drop) }.boxed_local()
    }

    fn written(&self) -> Version {
        self.hall.server.state.vault.memory.latest()
    }

    fn listen(&self) {
        let state = &self.hall.server.state;
        let alarm = state.alarms.set(&self.subject.key);
        drop(self.change.replace(alarm.rung().boxed_local()));
        self.alarm.replace(Some(alarm));
        if self.subject.tenant >= 0 {
            self.also(state.tenants.next_removal().boxed_local());
        }
    }

    fn check_tenant(&self) -> Result<(), Fault> {
        let tenant = self.subject.tenant;
        match tenant >= 0 && self.hall.lacks(tenant) {
            true => Err(Fault::genuine(ErrorCode::TENANT_REMOVED)),
            false => Ok(()),
        }
    }

    fn latest(&self) -> Version {
        self.hall.server.state.versions.current.get()
    }

    fn look(&self, latest: Version) -> Operation<()> {
        let reading = self.hall.read(&self.subject.key, latest);
        let found = self.found.clone();
        async move {
            found.replace(reading.await?.value);
            Ok(())
        }
        .boxed_local()
    }

    fn examine(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn report(&self, _: Version) {}

    fn found(&self) -> Option<Bytes> {
        self.found.borrow().clone()
    }

    fn has_room(&self) -> bool {
        self.hall.bytes.get() <= MOST_BYTES
    }

    fn occupy(&self, bytes: i64) {
        self.hall.bytes.update(|occupied| occupied + bytes);
    }

    fn listen_for_version(&self, version: Version) {
        self.also(self.reaching(version));
    }

    fn listen_briefly(&self) {}

    fn changed(&self) -> Operation<()> {
        self.change.replace(ready(Ok(())).boxed_local())
    }

    fn reaching(&self, version: Version) -> Operation<()> {
        let current = &self.hall.server.state.versions.current;
        current.at_least(version).boxed_local()
    }
}

struct Guest<H: Host> {
    hall: Rc<Hall<H>>,
    subject: Subject,
    reply: RefCell<Option<Reply>>,
    fired: Promise<Version>,
}

impl<H: Host> Guest<H> {
    fn send(&self, outcome: Result<WatchValueReply, ErrorCode>) {
        if let Some(reply) = self.reply.take() {
            reply(outcome);
        }
    }
}

impl<H: Host> Waiter for Guest<H> {
    type Host = H;
    type Signal = Fired;

    fn host(&self) -> &H {
        &self.hall.server.state.host
    }

    fn registry(&self) -> &Registry<Fired> {
        &self.hall.registry
    }

    fn subject(&self) -> &Subject {
        &self.subject
    }

    fn count(&self) {
        let ledger = &self.hall.server.state.vault.ledger;
        ledger.count(Count::WatchQueries);
        self.hall.watches.update(|watches| watches + 1);
    }

    fn occupy(&self, bytes: i64) {
        self.hall.bytes.update(|occupied| occupied + bytes);
    }

    fn leave(&self) {
        self.hall.watches.update(|watches| watches - 1);
    }

    fn is_settled(&self) -> bool {
        self.fired.is_settled()
    }

    fn fired(&self) -> Operation<Version> {
        self.fired.promised().boxed_local()
    }

    fn traffic(&self) -> Quiet {
        match self.hall.server.reading.traffic.get() {
            Traffic::Flowing => Quiet::Recent,
            Traffic::Quiet => Quiet::Quiet,
        }
    }

    fn patience(&self, traffic: Quiet) -> f64 {
        match traffic {
            Quiet::Recent => PATIENCE,
            Quiet::Quiet => QUIET_PATIENCE,
        }
    }

    fn traffic_changed(&self) -> Operation<()> {
        let traffic = &self.hall.server.reading.traffic;
        traffic.next_change().boxed_local()
    }

    fn answer(&self, version: Version) {
        self.send(Ok(reached(version)));
    }

    fn expire(&self) {
        self.send(Err(ErrorCode::TIMED_OUT));
    }

    fn refuse(&self, fault: Fault) -> Result<(), Fault> {
        match Audience::from(fault.code) {
            Audience::Client => {
                self.send(Err(fault.code));
                Ok(())
            }
            Audience::Server => Err(fault),
        }
    }
}
