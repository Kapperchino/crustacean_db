use std::{path::PathBuf, rc::Rc};

use crustacean_coordination::{
    chamber::{Admission, Chamber, ChamberSettings},
    nomination::Tempo,
    registry::Registry,
    seat::SeatSettings,
};
use crustacean_native_coordinator::{
    knobs::{self, Broadcasts},
    office::NativeOffice,
    requests::{office_calls, register_calls},
    store::LocalStore,
};
use crustacean_native_files::disk::Disk;
use crustacean_native_network::{
    cluster::Cluster,
    service::Inbox,
    station::{Native, NativeNetwork},
};
use crustacean_runtime::{event::Event, fault::Fault, host::Host, priority::Priority};
use crustacean_wire::{
    greeting::ProtocolVersion,
    interface::coordination::{ProtocolInfoReply, ProtocolInfoRequest},
    uid::Uid,
};
use futures::try_join;

const PROTOCOL: u64 = 10;
pub const REGISTER_FILES: &str = "coordination-";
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

pub struct Council {
    pub network: NativeNetwork,
    pub disk: Disk,
    pub folder: PathBuf,
    pub cluster: Cluster,
    pub broadcasts: Broadcasts,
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

impl Council {
    pub async fn sit(self) -> Result<(), Fault> {
        let Self {
            network,
            disk,
            folder,
            cluster,
            broadcasts,
        } = self;
        let host: Native = network.station().clone();
        let opened = Event::info(c"CoordinationServer")
            .unnamed()
            .detail(c"Folder", folder.display().to_string());
        host.report(opened);
        let knob_store = LocalStore::in_folder(disk.clone(), folder.clone(), KNOB_FILES);
        let store = Rc::new(LocalStore::in_folder(disk, folder, REGISTER_FILES));
        let registry = Registry::new(host, store.clone()).serve(register_calls(&network)?);
        let configuration = knobs::serve(network.clone(), knob_store, broadcasts);
        let office = NativeOffice::new(&network, cluster);
        let chamber = Chamber::new(office, store, SETTINGS).serve(office_calls(&network)?);
        try_join!(registry, chamber, configuration, tell_protocol(network)).map(drop)
    }
}
