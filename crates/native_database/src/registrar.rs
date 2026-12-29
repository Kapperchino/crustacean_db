use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::address::Address;
use crustacean_native_client::monitoring::{Registrant, Reply, Staleness, register};
use crustacean_native_network::{
    cluster::{Cluster, well_known},
    service::Interface,
    station::{Native, NativeNetwork},
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Hosted, Operation},
    trigger::Watched,
};
use crustacean_wire::{
    domain::Flag,
    interface::coordination::{ClientDbInfo, OpenDatabaseRequest},
};
use futures::FutureExt;

use crate::{
    knobs::RECONNECTION_DELAY,
    record::{Copy, Origin, Record, parsed},
};

const OPEN_DATABASE: u64 = 4;
const STALE_FILE: Bytes = Bytes::from_static(b"incorrect_cluster_file_contents");

pub type Directory = Rc<Watched<Option<ClientDbInfo>>>;

struct Desk {
    network: NativeNetwork,
    record: Rc<Record>,
    directory: Directory,
    cluster: Cluster,
    order: Vec<Address>,
    coordinator: Cell<usize>,
    stored: RefCell<Option<Cluster>>,
    issues: RefCell<Vec<Bytes>>,
    reply: RefCell<Option<Result<ClientDbInfo, Fault>>>,
    forward: RefCell<Option<Cluster>>,
}

#[derive(Clone)]
struct Registration(Rc<Desk>);

fn shuffled(host: &impl Host, mut addresses: Vec<Address>) -> Vec<Address> {
    (1..addresses.len()).for_each(|place| {
        let other = host.between(0..place as i64 + 1) as usize;
        addresses.swap(place, other);
    });
    addresses
}

impl Registration {
    fn describe(&self, event: Event) -> Event {
        let Desk { record, stored, .. } = &*self.0;
        let file = match record.origin() {
            Origin::Memory => String::new(),
            Origin::File(path) => path.to_string_lossy().into_owned(),
        };
        let stored = stored.borrow().as_ref().map(ToString::to_string);
        event
            .detail(c"ClusterFile", file)
            .detail(c"StoredConnectionString", stored.unwrap_or_default())
            .detail(c"CurrentConnectionString", record.cluster().to_string())
    }
}

impl Hosted for Registration {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.network.station()
    }
}

impl Registrant for Registration {
    fn coordinators(&self) -> usize {
        self.0.order.len()
    }

    fn prepare(&self, coordinator: usize) {
        self.0.coordinator.set(coordinator);
        self.0.record.consult(self.0.order[coordinator]);
        self.0.stored.take();
        self.0.issues.take();
    }

    fn compare_file(&self) -> Option<Operation<bool>> {
        let is_current = match self.0.record.copy() {
            Copy::Current => true,
            Copy::Other(stored) => {
                self.0.stored.replace(stored);
                false
            }
        };
        Some(async move { Ok(is_current) }.boxed_local())
    }

    fn stored_coordinators(&self) -> usize {
        let stored = self.0.stored.borrow();
        stored
            .as_ref()
            .map_or(0, |cluster| cluster.coordinators.len())
    }

    fn adopt_file(&self) -> Operation<()> {
        self.report(self.describe(Event::info(c"UpdatingConnectionStringFromFile").unnamed()));
        let stored = self.0.stored.take();
        self.0.forward.replace(stored.clone());
        let adopted = stored.map_or(Ok(()), |stored| self.0.record.adopt(stored));
        async move { adopted.map_err(|_| Fault::IO) }.boxed_local()
    }

    fn report_stale_file(&self, staleness: Staleness) {
        self.0.issues.borrow_mut().push(STALE_FILE);
        let severity = match staleness {
            Staleness::Lasting => Severity::Alarm,
            Staleness::Recent => Severity::Warning,
        };
        let stale = Event::new(severity, c"IncorrectClusterFileContents").unnamed();
        self.report(self.describe(stale));
    }

    fn ask(&self) -> Operation<()> {
        let desk = self.0.clone();
        let known = desk.directory.get().map(|info| info.id);
        async move {
            let place = well_known(desk.order[desk.coordinator.get()], OPEN_DATABASE);
            let coordinator = Interface::at(&desk.network, place);
            let request = |reply| OpenDatabaseRequest {
                issues: desk.issues.borrow().clone(),
                supported_versions: Vec::new(),
                trace_log_group: Bytes::new(),
                known_client_info: known.unwrap_or_default(),
                cluster_key: desk.cluster.key.clone().into(),
                coordinators: desk.cluster.network_addresses(),
                reply,
                hostnames: Vec::new(),
                internal: Flag::Off,
            };
            let answer = coordinator.attempt(0, request).await;
            desk.reply.replace(Some(answer));
            Ok(())
        }
        .boxed_local()
    }

    fn hear(&self) -> Result<Reply, Fault> {
        let reply = self.0.reply.borrow();
        match reply.as_ref() {
            None => Ok(Reply::Failed),
            Some(Err(fault)) => {
                let coordinator = self.0.order[self.0.coordinator.get()];
                self.report(
                    Event::info(c"MonitorProxiesConnectFailed")
                        .unnamed()
                        .detail(c"Error", fault.code.name())
                        .detail(c"Coordinator", coordinator.to_string()),
                );
                Ok(Reply::Failed)
            }
            Some(Ok(ClientDbInfo { forward: None, .. })) => Ok(Reply::Informed),
            Some(Ok(ClientDbInfo {
                forward: Some(forward),
                ..
            })) => {
                self.report(
                    Event::info(c"MonitorProxiesForwarding")
                        .unnamed()
                        .detail(c"NewConnStr", String::from_utf8_lossy(forward).into_owned())
                        .detail(c"OldConnStr", self.0.cluster.to_string()),
                );
                self.0.forward.replace(Some(parsed(forward)?));
                Ok(Reply::Forwarded)
            }
        }
    }

    fn keep_connection(&self) -> Option<Operation<()>> {
        let Desk {
            record, cluster, ..
        } = &*self.0;
        (record.cluster() != *cluster).then(|| {
            let adopted = record.adopt(cluster.clone());
            if adopted.is_err() {
                let unable = Event::new(Severity::Alarm, c"UnableToChangeConnectionFile");
                self.report(self.describe(unable.unnamed()));
            }
            async { Ok(()) }.boxed_local()
        })
    }

    fn proclaim(&self) {
        if let Some(Ok(info)) = self.0.reply.take() {
            self.0.directory.renew(Some(info));
        }
    }
}

pub async fn follow(
    network: NativeNetwork,
    record: Rc<Record>,
    directory: Directory,
) -> Result<(), Fault> {
    let mut cluster = record.cluster();
    loop {
        let registration = Registration(Rc::new(Desk {
            network: network.clone(),
            record: record.clone(),
            directory: directory.clone(),
            order: shuffled(network.station(), cluster.coordinators.clone()),
            cluster: cluster.clone(),
            coordinator: Cell::default(),
            stored: RefCell::default(),
            issues: RefCell::default(),
            reply: RefCell::default(),
            forward: RefCell::default(),
        }));
        register(registration.clone(), RECONNECTION_DELAY).await?;
        cluster = registration.0.forward.take().unwrap_or(cluster);
    }
}
