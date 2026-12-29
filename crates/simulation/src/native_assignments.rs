use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::uid::Uid;
use crustacean_exported::exported;
use crustacean_metacluster::{
    configuration::{Change, configure},
    creation::{Creating, Placement, Terms},
    groups::CapacityRule,
    office::{Link, Neighbor, Office, Side, Standing, Territory},
    removal::remove,
    renaming::rename,
    tenant::{Global, Setting},
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_tenancy::{
    book::Book,
    creation::Limits,
    entry::{Latch, LockWish},
    lookup::{Manner, find_group, find_tenant},
    stored::{storable, stored},
};
use futures::FutureExt;

use crate::{
    database::{FlowTransaction, RawTransaction},
    desk::{RawDesk, Seat},
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::Items,
    native_tenancy::{RawHandle, RawRenaming},
};

unsafe extern "C-unwind" {
    fn crustacean_assignments_drop(desk: *mut RawDesk);
    fn crustacean_assignments_begin(desk: *mut RawDesk) -> *mut RawTransaction;
    fn crustacean_assignments_neighbor(desk: *mut RawDesk, connection: Items<u8>) -> *mut RawDesk;
    fn crustacean_assignments_unique_id() -> Uid;
    fn crustacean_neighbor_drop(neighbor: *mut RawDesk);
    fn crustacean_neighbor_open(neighbor: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_neighbor_begin(neighbor: *mut RawDesk) -> *mut RawTransaction;
}

#[derive(Clone)]
pub struct FlowNeighbor(Seat);

impl Neighbor for FlowNeighbor {
    type Transaction = FlowTransaction;

    fn open(&self) -> Operation<()> {
        finished(unsafe { crustacean_neighbor_open(self.0.raw()) })
    }

    fn begin(&self) -> FlowTransaction {
        FlowTransaction::received(unsafe { crustacean_neighbor_begin(self.0.raw()) })
    }
}

#[derive(Default)]
struct Residence {
    standing: RefCell<Standing>,
    home: RefCell<Option<FlowNeighbor>>,
}

#[derive(Clone)]
pub struct FlowTerritory {
    residence: Rc<Residence>,
    desk: Seat,
}

impl FlowTerritory {
    pub fn received(desk: *mut RawDesk) -> Self {
        Self {
            residence: Rc::default(),
            desk: Seat::taken(desk, crustacean_assignments_drop),
        }
    }
}

impl Hosted for FlowTerritory {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.desk.host
    }
}

impl Office for FlowTerritory {
    type Transaction = FlowTransaction;

    fn begin(&self, side: Side) -> FlowTransaction {
        match side {
            Side::Management => {
                FlowTransaction::received(unsafe { crustacean_assignments_begin(self.desk.raw()) })
            }
            Side::Data => {
                let home = self.residence.home.borrow();
                home.as_ref().expect("a data cluster is open").begin()
            }
        }
    }

    fn standing(&self) -> Result<Standing, Fault> {
        Ok(self.residence.standing.borrow().clone())
    }

    fn keep(&self, standing: &Standing) {
        self.residence.standing.replace(standing.clone());
        match standing.link {
            Link::Closed => drop(self.residence.home.take()),
            Link::Open => {}
        }
    }

    fn open(&self) -> Operation<()> {
        let territory = self.clone();
        async move {
            let cluster = territory.standing()?.cluster;
            let cluster = cluster.ok_or_else(|| Fault::violated("a data cluster is known"))?;
            let home = territory.neighbor(&cluster.connection);
            home.open().await?;
            territory.adopt(home);
            Ok(())
        }
        .boxed_local()
    }
}

impl Territory for FlowTerritory {
    type Neighbor = FlowNeighbor;

    fn neighbor(&self, connection: &Bytes) -> FlowNeighbor {
        let connection = connection.as_ref().into();
        let neighbor = unsafe { crustacean_assignments_neighbor(self.desk.raw(), connection) };
        FlowNeighbor(Seat::taken(neighbor, crustacean_neighbor_drop))
    }

    fn adopt(&self, neighbor: FlowNeighbor) {
        drop(self.residence.home.replace(Some(neighbor)));
        self.residence.standing.borrow_mut().link = Link::Open;
    }

    fn apart(&self) -> Self {
        Self {
            residence: Rc::default(),
            desk: self.desk.clone(),
        }
    }

    fn unique_id(&self) -> crustacean_wire::uid::Uid {
        let Uid([first, second]) = unsafe { crustacean_assignments_unique_id() };
        crustacean_wire::uid::Uid { first, second }
    }
}

#[repr(C)]
pub struct RawSetting {
    name: Items<u8>,
    value: *const Items<u8>,
}

impl RawSetting {
    unsafe fn setting(&self) -> Setting {
        Setting {
            name: unsafe { self.name.to_bytes() },
            value: unsafe { self.value.as_ref().map(|value| value.to_bytes()) },
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_assignments_create(
    desk: *mut RawDesk,
    tenant: Items<u8>,
    placement: Placement,
    terms: Terms,
    completion: RawCompletion,
) -> u64 {
    let territory = FlowTerritory::received(desk);
    let tenant = stored(&unsafe { tenant.to_bytes() });
    completion.run(async move {
        Creating::new(territory, tenant?, placement, terms)
            .run()
            .await
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_assignments_configure(
    desk: *mut RawDesk,
    name: Items<u8>,
    settings: Items<RawSetting>,
    rule: CapacityRule,
    completion: RawCompletion,
) -> u64 {
    let settings = unsafe { settings.as_slice() }.iter();
    let settings = settings.map(|setting| unsafe { setting.setting() });
    let change = Change::Settings {
        settings: settings.collect(),
        rule,
    };
    let name = unsafe { name.to_bytes() };
    completion.run(configure(FlowTerritory::received(desk), name, change))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_assignments_lock(
    desk: *mut RawDesk,
    name: Items<u8>,
    latch: u8,
    id: Uid,
    completion: RawCompletion,
) -> u64 {
    let territory = FlowTerritory::received(desk);
    let name = unsafe { name.to_bytes() };
    let Uid([first, second]) = id;
    let id = crustacean_wire::uid::Uid { first, second };
    completion.run(async move {
        let latch =
            Latch::of_byte([latch]).map_err(|_| Fault::violated("a lock state is known"))?;
        configure(territory, name, Change::Lock(LockWish { latch, id })).await
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_assignments_rename(
    desk: *mut RawDesk,
    names: RawRenaming,
    limits: Limits,
    completion: RawCompletion,
) -> u64 {
    let names = unsafe { names.renaming() };
    completion.run(rename(FlowTerritory::received(desk), names, limits))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_assignments_remove(
    desk: *mut RawDesk,
    tenant: RawHandle,
    limits: Limits,
    completion: RawCompletion,
) -> u64 {
    let tenant = unsafe { tenant.handle() };
    completion.run(remove(FlowTerritory::received(desk), tenant, limits))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_assignments_find(
    transaction: *mut RawTransaction,
    tenant: RawHandle,
    manner: Manner,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let tenant = unsafe { tenant.handle() };
    completion.run(async move {
        let found = match manner {
            Manner::Within => Book::<_, Global>::of(&transaction).perhaps(tenant).await,
            Manner::Persistent => find_tenant::<_, Global>(transaction, tenant).await,
        };
        found.map(|tenant| tenant.as_ref().map(storable))
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_assignments_group(
    transaction: *mut RawTransaction,
    name: Items<u8>,
    manner: Manner,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let name = unsafe { name.to_bytes() };
    completion.run(async move {
        let found = match manner {
            Manner::Within => {
                let book = Book::<_, Global>::of(&transaction);
                book.known_group(&name).await
            }
            Manner::Persistent => find_group::<_, Global>(transaction, &name).await,
        };
        found.map(|group| group.as_ref().map(storable))
    })
}
