use std::{path::PathBuf, rc::Rc};

use crustacean_coordination::{
    chamber::{Admission, Chamber, ChamberSettings},
    nomination::Tempo,
    registry::Registry,
    seat::SeatSettings,
};
use crustacean_core::address::Address;
use crustacean_native_files::disk::Disk;
use crustacean_native_network::{
    cluster::Cluster,
    service::Inbox,
    station::{Native, NativeNetwork},
};
use crustacean_runtime::{fault::Fault, priority::Priority};
use crustacean_transport::{entrance::Entrance, station::Station};
use crustacean_wire::{
    greeting::ProtocolVersion,
    interface::coordination::{ProtocolInfoReply, ProtocolInfoRequest},
    uid::Uid,
};
use futures::try_join;

use crate::{
    knobs::{self, Broadcasts},
    office::NativeOffice,
    presence::{introduce, stream},
    requests::{office_calls, register_calls},
    store::LocalStore,
};

const PROTOCOL: u64 = 10;
const REGISTER_FILES: &str = "coordination-";
const KNOB_FILES: &str = "globalconf-";
const SETTINGS: ChamberSettings = ChamberSettings {
    seat: SeatSettings {
        tempo: Tempo {
            shortest_wait: 0.1,
            longest_wait: 5.0,
            growth: 1.2,
            polling: 1.0,
        },
        crowd_limit: 100_000,
        usual_crowd: 1_000.0,
        clearing_time: 2.0,
        contact_patience: 2.0,
        visit_interval: 30.0,
    },
    admission: Admission::AnyCluster,
    forward_patience: 600.0,
};

pub struct Coordinator {
    pub network: NativeNetwork,
    pub disk: Disk,
    pub folder: PathBuf,
    pub cluster: Cluster,
    pub address: Address,
}

async fn tell_protocol(network: NativeNetwork) -> Result<(), Fault> {
    let token = Uid::well_known(PROTOCOL);
    let inbox: Inbox<ProtocolInfoRequest> =
        Inbox::well_known(&network, token, Priority::DEFAULT_ENDPOINT)?;
    loop {
        let asked = inbox.next().await?;
        asked.caller.answer(Ok(ProtocolInfoReply {
            version: ProtocolVersion::PLAIN.0,
        }));
    }
}

impl Coordinator {
    pub async fn run(self) -> Result<(), Fault> {
        let Self {
            network,
            disk,
            folder,
            cluster,
            address,
        } = self;
        let knob_store = LocalStore::in_folder(disk.clone(), folder.clone(), KNOB_FILES);
        let store = Rc::new(LocalStore::in_folder(disk, folder, REGISTER_FILES));
        let host: Native = network.station().clone();
        let registry = Registry::new(host, store.clone()).serve(register_calls(&network)?);
        let own = network.station().contact();
        let broadcasts = Broadcasts::open(&network, stream(own));
        let interface = broadcasts.interface.clone();
        let presence = introduce(network.clone(), cluster.clone(), own, interface);
        let configuration = knobs::serve(network.clone(), knob_store, broadcasts);
        let office = NativeOffice::new(&network, cluster);
        let chamber = Chamber::new(office, store, SETTINGS).serve(office_calls(&network)?);
        let listening = Entrance(network.clone()).listen(address);
        try_join!(
            listening,
            registry,
            chamber,
            configuration,
            presence,
            tell_protocol(network)
        )?;
        Ok(())
    }
}
