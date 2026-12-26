use bytes::Bytes;
use crustacean_exported::exported;
use crustacean_metacluster::{
    cluster::{ClusterState, DataCluster},
    context::{Context, Reception, Welcome},
    office::{Link, Membership, Office, Side, Standing},
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_tenancy::{
    registration::{Registration, RegistrationEntry},
    stored::{storable, stored},
};

use crate::{
    database::{FlowTransaction, RawTransaction},
    desk::{RawDesk, Seat},
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::Items,
};

#[repr(C)]
struct RawStanding {
    cluster_name: *const Items<u8>,
    registration: *const Items<u8>,
    entry: *const Items<u8>,
    connection: *const Items<u8>,
    tolerated: Items<i32>,
    open: i32,
    registered: i32,
}

unsafe extern "C-unwind" {
    fn crustacean_metacluster_drop(desk: *mut RawDesk);
    fn crustacean_metacluster_begin(desk: *mut RawDesk, side: Side) -> *mut RawTransaction;
    fn crustacean_metacluster_standing(desk: *mut RawDesk) -> RawStanding;
    fn crustacean_metacluster_keep(desk: *mut RawDesk, standing: *const RawStanding);
    fn crustacean_metacluster_open(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_metacluster_work(desk: *mut RawDesk) -> *mut RawOperation;
}

unsafe fn perhaps(text: *const Items<u8>) -> Option<Bytes> {
    unsafe { text.as_ref().map(|text| text.to_bytes()) }
}

impl RawStanding {
    unsafe fn standing(&self) -> Result<Standing, Fault> {
        let [cluster_name, registration, entry, connection] = [
            self.cluster_name,
            self.registration,
            self.entry,
            self.connection,
        ]
        .map(|text| unsafe { perhaps(text) });
        let registration = registration
            .map(|value| Registration::try_from(stored::<RegistrationEntry>(&value)?))
            .transpose()?;
        let entry = entry.map(|value| stored(&value)).transpose()?;
        let tolerated = unsafe { self.tolerated.as_slice() }.iter();
        Ok(Standing {
            cluster_name,
            registration,
            cluster: entry
                .zip(connection)
                .map(|(entry, connection)| DataCluster { entry, connection }),
            link: match self.open {
                0 => Link::Closed,
                _ => Link::Open,
            },
            membership: match self.registered {
                0 => Membership::Unregistered,
                _ => Membership::Registered,
            },
            tolerated: tolerated
                .map(|state| ClusterState::of_number(*state))
                .collect::<Result<_, _>>()?,
        })
    }
}

#[derive(Clone)]
struct FlowOffice(Seat);

impl FlowOffice {
    fn received(desk: *mut RawDesk) -> Self {
        Self(Seat::taken(desk, crustacean_metacluster_drop))
    }

    fn work(&self) -> Operation<()> {
        finished(unsafe { crustacean_metacluster_work(self.0.raw()) })
    }
}

impl Hosted for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Office for FlowOffice {
    type Transaction = FlowTransaction;

    fn begin(&self, side: Side) -> FlowTransaction {
        FlowTransaction::received(unsafe { crustacean_metacluster_begin(self.0.raw(), side) })
    }

    fn standing(&self) -> Result<Standing, Fault> {
        unsafe { crustacean_metacluster_standing(self.0.raw()).standing() }
    }

    fn keep(&self, standing: &Standing) {
        let registration = standing
            .registration
            .clone()
            .map(|registration| storable(&RegistrationEntry::from(registration)));
        let cluster = standing.cluster.as_ref();
        let entry = cluster.map(|cluster| storable(&cluster.entry));
        let connection = cluster.map(|cluster| cluster.connection.clone());
        let texts = [
            standing.cluster_name.clone(),
            registration,
            entry,
            connection,
        ];
        let items = texts
            .each_ref()
            .map(|text| text.as_ref().map(|text| Items::from(text.as_ref())));
        let [cluster_name, registration, entry, connection] = items
            .each_ref()
            .map(|text| text.as_ref().map_or(std::ptr::null(), std::ptr::from_ref));
        let tolerated: Vec<i32> = standing
            .tolerated
            .iter()
            .map(|state| *state as i32)
            .collect();
        let standing = RawStanding {
            cluster_name,
            registration,
            entry,
            connection,
            tolerated: Items::from(tolerated.as_slice()),
            open: i32::from(standing.link == Link::Open),
            registered: i32::from(standing.membership == Membership::Registered),
        };
        unsafe { crustacean_metacluster_keep(self.0.raw(), &raw const standing) };
    }

    fn open(&self) -> Operation<()> {
        finished(unsafe { crustacean_metacluster_open(self.0.raw()) })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_metacluster_manage(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    let office = FlowOffice::received(desk);
    completion.run(async move {
        let context = Context::from(office.clone());
        context.manage(async |_| office.work().await).await
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_metacluster_reach(
    desk: *mut RawDesk,
    disconnected: Reception,
    mismatched: Reception,
    completion: RawCompletion,
) -> u64 {
    let office = FlowOffice::received(desk);
    let welcome = Welcome {
        disconnected,
        mismatched,
    };
    completion.run(async move {
        let context = Context::from(office.clone());
        context.reach(welcome, async |_| office.work().await).await
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_metacluster_choose(
    desk: *mut RawDesk,
    transaction: *mut RawTransaction,
    name: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let office = FlowOffice::received(desk);
    let transaction = FlowTransaction::received(transaction);
    let name = unsafe { name.to_bytes() };
    completion.run(async move { Context::from(office).choose(&transaction, name).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_metacluster_leave(desk: *mut RawDesk) {
    let left = Context::from(FlowOffice::received(desk)).leave();
    left.expect("the context is readable");
}
