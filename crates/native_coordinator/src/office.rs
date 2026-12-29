use std::rc::Rc;

use bytes::Bytes;
use crustacean_coordination::{
    identity::Identity,
    office::{Departure, Office},
};
use crustacean_core::error::ErrorCode;
use crustacean_native_network::{
    cluster::Cluster,
    station::{Native, NativeNetwork},
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_transport::station::Station;
use futures::{FutureExt, future::pending};

use crate::{audience::NativeAudience, translation::identity};

struct Desk {
    network: NativeNetwork,
    cluster: Cluster,
}

#[derive(Clone)]
pub struct NativeOffice(Rc<Desk>);

impl NativeOffice {
    pub fn new(network: &NativeNetwork, cluster: Cluster) -> Self {
        Self(Rc::new(Desk {
            network: network.clone(),
            cluster,
        }))
    }

    fn note_role(&self, transition: &'static str) {
        self.host().report(
            Event::info(c"Role")
                .unnamed()
                .detail(c"Transition", transition)
                .detail(c"As", "Coordinator")
                .tracked("Coordinator".to_owned()),
        );
    }
}

impl Office for NativeOffice {
    type Host = Native;
    type Audience = NativeAudience;

    fn host(&self) -> &Native {
        self.0.network.station()
    }

    fn fresh_identity(&self) -> Identity {
        identity(self.host().random_id())
    }

    fn audience(&self) -> NativeAudience {
        NativeAudience::new(&self.0.network)
    }

    fn connection(&self) -> Bytes {
        self.0.cluster.connection()
    }

    fn cluster_name(&self) -> Bytes {
        self.0.cluster.name().to_owned().into()
    }

    fn cluster_key(&self) -> Bytes {
        self.0.cluster.key.clone().into()
    }

    fn coordinators_in(&self, contacts: &Cluster) -> Bytes {
        let places: Vec<String> = contacts
            .coordinators()
            .iter()
            .map(ToString::to_string)
            .collect();
        places.join(",").into()
    }

    fn normalized(&self, connection: &Bytes) -> Result<Bytes, Fault> {
        let text = String::from_utf8_lossy(connection);
        let cluster: Result<Cluster, _> = text.parse();
        cluster
            .map(|cluster| cluster.connection())
            .map_err(|_| Fault::genuine(ErrorCode::CONNECTION_STRING_INVALID))
    }

    fn take_role(&self) {
        self.note_role("Begin");
    }

    fn keep_role(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn leave_role(&self, _departure: Departure) {
        self.note_role("End");
    }
}
