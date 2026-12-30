use crustacean_core::error::ErrorCode;
use crustacean_encryption::{
    rest::connector::RestConnector,
    simulated::{Locations, SimulatedKms},
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
};
use futures::FutureExt;

use crate::{
    household::Household,
    key_proxy::{errands::Errands, remote::RemoteKms, settings::Service, vault::TrialVault},
    voice::Voice,
};

pub fn open(
    household: &Household,
    proxy: &Voice,
    errands: &Errands,
) -> Result<Operation<()>, Fault> {
    let settings = &household.keys;
    let voice = Voice {
        host: proxy.host.clone(),
        id: errands.id,
    };
    let announce = || {
        proxy.report(
            Event::info(c"EKPActiveKmsConnector")
                .detail(c"ConnectorType", settings.service.name())
                .detail(c"InfId", errands.id.abbreviated()),
        );
    };
    match settings.service {
        Service::Unknown => Err(Fault::genuine(ErrorCode::NOT_IMPLEMENTED)),
        Service::Rest => {
            announce();
            let outside = RemoteKms::open(&voice, errands.clone(), settings)?;
            Ok(RestConnector::new(voice, outside).serve().boxed_local())
        }
        Service::Trial => {
            announce();
            let started = Event::info(c"SimEncryptKmsProxyInit");
            voice.report(started.detail(c"MaxEncryptKeys", settings.trial_keys as i64));
            let vault = TrialVault {
                voice: voice.clone(),
                errands: errands.clone(),
                most_keys: settings.trial_keys,
                place: settings.trial_place.clone(),
            };
            let kms = SimulatedKms::new(voice, vault, Locations::default(), settings.key_lifetime);
            Ok(kms.serve().boxed_local())
        }
    }
}
