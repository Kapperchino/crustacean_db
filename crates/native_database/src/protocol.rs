use crustacean_native_network::{cluster::well_known, service::Remote};
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};
use crustacean_wire::interface::coordination::ProtocolInfoRequest;
use futures::future::{FutureExt, select_all};

use crate::database::NativeDatabase;

const PROTOCOL: u64 = 10;
const RETRY: f64 = 0.1;

async fn reported(database: NativeDatabase, coordinator: usize) -> Result<u64, Fault> {
    let mut version = None;
    while version.is_none() {
        let coordinators = database.record().cluster().coordinators;
        let address = coordinators[coordinator % coordinators.len()];
        let place = well_known(address, PROTOCOL);
        let remote: Remote<ProtocolInfoRequest> = Remote::at(database.network(), place);
        version = match remote.attempt(|reply| ProtocolInfoRequest { reply }).await {
            Ok(reply) => Some(reply.version),
            Err(_) => {
                let host = database.host();
                host.pause_about(RETRY, Priority::DEFAULT_DELAY).await?;
                None
            }
        };
    }
    version.ok_or(Fault::INTERNAL)
}

pub async fn server_protocol(database: NativeDatabase, known: Option<u64>) -> Result<u64, Fault> {
    let mut found = None;
    while found.is_none() {
        let coordinators = database.record().cluster().coordinators.len();
        let asked = (0..coordinators).map(|place| reported(database.clone(), place).boxed_local());
        let (version, _, _) = select_all(asked).await;
        found = version.map(Some)?.filter(|version| Some(*version) != known);
        if found.is_none() {
            let host = database.host();
            host.pause(1.0, Priority::DEFAULT_DELAY).await?;
        }
    }
    found.ok_or(Fault::INTERNAL)
}
