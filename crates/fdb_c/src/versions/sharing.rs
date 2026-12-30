use std::{cell::RefCell, collections::HashMap, ffi::c_void, ptr, sync::Arc};

use crustacean_native_client::{
    multi_version::Protocol,
    switching::{Held, Naming, SharedState, share},
};
use crustacean_native_network::station::Native;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Hosted, Operation},
    shared::Shared,
};
use futures::{FutureExt, future::ready};

use crate::versions::{
    calls::asked,
    hub::{Address, Connection},
};

thread_local! {
    static HELD: RefCell<HashMap<String, Common>> = RefCell::default();
}

#[repr(C)]
struct Leading {
    protocol: u64,
    release: Option<unsafe extern "C" fn(*mut c_void)>,
}

struct Common {
    protocol: Protocol,
    state: Shared<usize>,
}

#[derive(Clone)]
struct Sharer {
    host: Native,
    cluster: String,
    protocol: Protocol,
    connection: Arc<Connection>,
}

impl Hosted for Sharer {
    type Host = Native;

    fn host(&self) -> &Native {
        &self.host
    }
}

async fn created(connection: Arc<Connection>) -> Result<usize, Fault> {
    let state = asked(
        connection.client(),
        |api| {
            let create = api.fdb_database_create_shared_state?;
            Some(unsafe { create(connection.database()) })
        },
        |api, future, out: *mut Address| {
            let get = api.fdb_future_get_shared_state?;
            Some(unsafe { get(future, out.cast()) })
        },
    );
    state.await.map(|Address(state)| state)
}

impl Sharer {
    fn tell(&self, event: Event) {
        let event = event.unnamed().detail(c"ClusterId", self.cluster.clone());
        self.report(event.detail(c"ProtocolVersion", format!("{:x}", self.protocol.0)));
    }
}

impl SharedState for Sharer {
    fn naming(&self) -> Naming {
        Naming::ByConnection
    }

    fn read_name(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        ready(Err(fault)).boxed_local()
    }

    fn held(&self) -> Held {
        let known = HELD.with_borrow(|held| held.get(&self.cluster).map(|held| held.protocol));
        match known {
            None => Held::Nothing,
            Some(protocol) if protocol == self.protocol => Held::OwnVersion,
            Some(_) => Held::OtherVersion,
        }
    }

    fn create(&self) {
        self.tell(Event::info(c"CreatingClusterSharedState"));
        let common = Common {
            protocol: self.protocol,
            state: Shared::launch(created(self.connection.clone())),
        };
        let earlier = HELD.with_borrow_mut(|held| held.insert(self.cluster.clone(), common));
        drop(earlier);
    }

    fn refuse(&self) {
        self.tell(Event::error(c"ClusterStateProtocolVersionMismatch"));
    }

    fn join(&self) -> Operation<()> {
        self.tell(Event::info(c"SettingClusterSharedState"));
        let state = HELD.with_borrow(|held| Some(held.get(&self.cluster)?.state.promised()));
        let connection = self.connection.clone();
        async move {
            let state = state.ok_or(Fault::INTERNAL)?.await?;
            if let Some(set) = connection.client().api.fdb_database_set_shared_state {
                let state = ptr::with_exposed_provenance_mut(state);
                unsafe { set(connection.database(), state) };
            }
            Ok(())
        }
        .boxed_local()
    }
}

pub async fn shared(
    host: &Native,
    cluster: String,
    protocol: Protocol,
    connection: &Arc<Connection>,
) {
    let sharer = Sharer {
        host: host.clone(),
        cluster,
        protocol,
        connection: connection.clone(),
    };
    if let Err(fault) = share(sharer.clone()).await {
        let failed = Event::info(c"ClusterSharedStateUpdateError");
        sharer.tell(failed.detail(c"ErrorCode", i64::from(fault.code.0)));
    }
}

unsafe fn release(state: usize) {
    let state: *mut c_void = ptr::with_exposed_provenance_mut(state);
    if !state.is_null()
        && let Some(release) = unsafe { (*state.cast::<Leading>()).release }
    {
        unsafe { release(state) };
    }
}

pub fn forget(cluster: &str, protocol: Protocol) {
    let common = HELD.with_borrow_mut(|held| {
        let is_own = held
            .get(cluster)
            .is_some_and(|held| held.protocol == protocol);
        is_own.then(|| held.remove(cluster)).flatten()
    });
    let state = common.and_then(|common| common.state.promised().outcome());
    if let Some(Ok(state)) = state {
        unsafe { release(state) };
    }
}
