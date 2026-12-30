use std::{cell::Cell, collections::BTreeMap, future::ready, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction, transact};
use crustacean_core::key::KeyRange;
use crustacean_native_network::service::Asked;
use crustacean_runtime::{
    crew::Crew,
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_shard_movement::{
    distribution_switch::Distribution,
    enquiries::locations,
    identity::Id,
    keyspace::SERVER_LIST,
    lease::Lease,
    reasons::AUDIT_NOT_CANCELLED,
    scrub::{
        desk::{Answer, Desk, Order},
        office::{Exam, Office, Place, ScrubRules},
        record::{Engine, Kind},
    },
};
use crustacean_wire::{
    domain::Flag,
    interface::audit::{TriggerAuditRequest, TriggeredAudit},
    uid::Uid,
};
use futures::{FutureExt, TryFutureExt};

use super::{
    database::MoveDatabase,
    mover::{Depot, NativeMover},
    store::{Store, id, uid},
};
use crate::voice::Voice;

const UNSET: &[u8] = b"[unset]";
const MOST_SERVERS: usize = 1_000_000;

pub type Audits = Desk<AuditOffice>;

#[derive(Clone)]
pub struct AuditOffice {
    depot: Rc<Depot>,
    lease: Rc<Cell<Lease>>,
    crew: Rc<Crew>,
}

impl AuditOffice {
    pub fn new(depot: &Rc<Depot>, lease: &Rc<Cell<Lease>>, crew: &Rc<Crew>) -> Self {
        Self {
            depot: depot.clone(),
            lease: lease.clone(),
            crew: crew.clone(),
        }
    }
}

impl Hosted for AuditOffice {
    type Host = Voice;

    fn host(&self) -> &Voice {
        self.depot.voice()
    }
}

impl Office for AuditOffice {
    type Database = MoveDatabase;
    type Server = Store;

    fn id(&self) -> Id {
        id(self.depot.voice().id)
    }

    fn lease(&self) -> Lease {
        self.lease.get()
    }

    fn rules(&self) -> &ScrubRules {
        &self.depot.settings().audits
    }

    fn database(&self) -> &MoveDatabase {
        self.depot.database()
    }

    fn is_enabled(&self) -> bool {
        self.depot.distribution().get() == Distribution::On
    }

    fn random_id(&self) -> Id {
        id(Uid::random())
    }

    fn employ(&self, work: Operation<()>) {
        self.crew.add(work);
    }

    fn servers(&self) -> Operation<Vec<Store>> {
        let depot = self.depot.clone();
        async move {
            let listed = KeyRange::starting_with(SERVER_LIST.into());
            let rows = transact(&depot.database().0, async |transaction| {
                transaction.claim(Privilege::ReadSystemKeys)?;
                transaction.claim(Privilege::LockAware)?;
                transaction.scan(&listed, MOST_SERVERS).await?.complete()
            });
            let rows = rows.await?.into_iter();
            rows.map(|row| Store::listed(depot.network(), &row.value))
                .collect()
        }
        .boxed_local()
    }

    fn places(&self, keys: &KeyRange) -> Operation<Vec<Place<Store>>> {
        let mover = NativeMover::new(&self.depot, Rc::default());
        let found = locations(mover, keys.clone());
        let places = found.map_ok(|found| {
            let places = found.into_iter().map(|location| Place {
                keys: location.keys,
                groups: by_datacenter(location.servers),
            });
            places.collect()
        });
        places.boxed_local()
    }

    fn engine(&self, server: &Store) -> Operation<Result<Engine, Fault>> {
        server.engine()
    }

    fn examine(&self, server: &Store, exam: &Exam) -> Operation<()> {
        server.examine(exam)
    }
}

fn by_datacenter(servers: Vec<Store>) -> Vec<Vec<Store>> {
    let mut groups: BTreeMap<Bytes, Vec<Store>> = BTreeMap::new();
    servers.into_iter().for_each(|server| {
        let datacenter = server.datacenter().unwrap_or(Bytes::from_static(UNSET));
        groups.entry(datacenter).or_default().push(server);
    });
    groups.into_values().collect()
}

pub fn handle(audits: &Audits, asked: Asked<TriggerAuditRequest>) -> Operation<()> {
    let Asked { request, caller } = asked;
    let answer: Answer = Box::new(move |launched| {
        let launched = launched.map(|audit| TriggeredAudit { id: uid(audit) });
        caller.answer(launched.map_err(|fault| fault.code));
    });
    let refuse = |answer: Answer, code| {
        answer(Err(Fault::genuine(code)));
        ready(Ok(())).boxed_local()
    };
    let (audits, audit) = (audits.clone(), id(request.id));
    match (Kind::try_from(request.kind as i32), request.cancel) {
        (Err(code), _) => refuse(answer, code),
        (Ok(_), Flag::On) if audit.is_none() => refuse(answer, AUDIT_NOT_CANCELLED),
        (Ok(kind), Flag::On) => audits.cancel(kind, audit, answer).boxed_local(),
        (Ok(kind), Flag::Off) => {
            let order = Order {
                kind,
                keys: request.range,
                engine: Engine(request.store_type.kind as i32),
            };
            audits.request(order, answer).boxed_local()
        }
    }
}
