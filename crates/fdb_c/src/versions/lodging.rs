use std::sync::{Arc, Mutex, Weak};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;

use crate::{
    clients::Client,
    convert::lock,
    errors::checked,
    exports::Api,
    future::FdbFuture,
    tenant::FdbTenant,
    versions::{
        Station,
        hub::{Connection, Hub},
        quest::{Held, Service},
        relay::{Ending, Inner, Relay},
        signal::{Listener, Seat, Signal},
    },
};

struct Room {
    client: Arc<Client>,
    tenant: *mut FdbTenant,
}

unsafe impl Send for Room {}
unsafe impl Sync for Room {}

impl Drop for Room {
    fn drop(&mut self) {
        if let Some(destroy) = self.client.api.fdb_tenant_destroy {
            unsafe { destroy(self.tenant) };
        }
    }
}

impl Room {
    fn open(connection: &Connection, name: &Bytes) -> Option<Self> {
        let open = connection.client().api.fdb_database_open_tenant?;
        let mut tenant = std::ptr::null_mut();
        let (name, length) = (name.as_ptr(), name.len() as i32);
        let opened = unsafe { open(connection.database(), name, length, &raw mut tenant) };
        checked(opened).ok()?;
        Some(Self {
            client: connection.client().clone(),
            tenant,
        })
    }

    fn begin(&self) -> Option<Held> {
        let create = self.client.api.fdb_tenant_create_transaction?;
        let mut transaction = std::ptr::null_mut();
        checked(unsafe { create(self.tenant, &raw mut transaction) }).ok()?;
        Some(Held::new(&self.client, transaction))
    }
}

struct Stay {
    room: Option<Arc<Room>>,
    changed: Arc<Signal>,
    seat: Option<Seat>,
}

pub struct Lodging {
    hub: Arc<Hub>,
    name: Bytes,
    stay: Mutex<Stay>,
}

impl Listener for Lodging {
    fn told(self: Arc<Self>, _: ErrorCode) {
        self.settle_in();
    }
}

impl Lodging {
    pub fn open(hub: Arc<Hub>, name: Bytes) -> Arc<Self> {
        let lodging = Arc::new(Self {
            hub,
            name,
            stay: Mutex::new(Stay {
                room: None,
                changed: Arc::default(),
                seat: None,
            }),
        });
        lodging.settle_in();
        lodging
    }

    pub fn hub(&self) -> &Arc<Hub> {
        &self.hub
    }

    fn settle_in(self: &Arc<Self>) {
        let this: Weak<Self> = Arc::downgrade(self);
        let (connection, seat) = self.hub.follow(this);
        let room = connection.and_then(|connection| Room::open(&connection, &self.name));
        let next = Stay {
            room: room.map(Arc::new),
            changed: Arc::default(),
            seat,
        };
        let earlier = std::mem::replace(&mut *lock(&self.stay), next);
        earlier.changed.tell(ErrorCode::CLUSTER_VERSION_CHANGED);
        drop(earlier.seat);
    }

    fn room(&self) -> (Option<Arc<Room>>, Arc<Signal>) {
        let stay = lock(&self.stay);
        (stay.room.clone(), stay.changed.clone())
    }

    pub fn begin(&self) -> Service {
        let (room, changed) = self.room();
        let held = room.and_then(|room| room.begin()).map(Arc::new);
        Service { held, changed }
    }
}

impl Station for Lodging {
    type Handle = FdbTenant;

    fn ask(
        &self,
        call: impl FnOnce(&Api, *mut FdbTenant) -> Option<*mut FdbFuture>,
    ) -> *mut FdbFuture {
        let (room, changed) = self.room();
        match (room, self.hub.failure()) {
            (Some(room), _) => match Inner::of(&room.client, |api| call(api, room.tenant)) {
                Ok(inner) => Relay::start(Some(inner), &[&changed], Ending::Plain),
                Err(error) => Relay::settled(Err(error)),
            },
            (None, Some(error)) => Relay::settled(Err(error)),
            (None, None) => Relay::start(None, &[&changed], Ending::Plain),
        }
    }
}
