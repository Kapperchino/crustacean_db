use std::rc::Rc;

use crustacean_encryption::proxy::KeyProxy;
use crustacean_native_network::service::Asked;
use crustacean_runtime::{event::Event, fault::Fault, host::Host};
use crustacean_wire::interface::{
    coordination::EncryptKeyProxyInterface, recruitment::InitializeEncryptKeyProxyRequest,
};
use crustacean_worker::role::Role;
use futures::FutureExt;

use crate::{doors::Doors, employment::Post, household::Household, voice::Voice};

use self::{counter::Counter, desk::KeyDesk, errands::Errands};

pub mod counter;
pub mod desk;
pub mod errands;
pub mod management;
pub mod remote;
pub mod settings;
pub mod vault;

struct Seat(Rc<Household>);

impl Drop for Seat {
    fn drop(&mut self) {
        self.0.key_proxy.set(None);
    }
}

async fn serve(household: Rc<Household>, counter: Counter) -> Result<(), Fault> {
    let _seat = Seat(household.clone());
    let Counter { voice, duty, .. } = &counter;
    let errands = Errands::default();
    let settings = household.keys.proxy(voice.id, errands.id, *duty);
    voice.report(Event::info(c"EKPStart").detail(c"KmsConnectorInf", errands.id.abbreviated()));
    let service = management::open(&household, voice, &errands)?;
    let voice = voice.clone();
    let desk = KeyDesk::open(counter, errands, service);
    KeyProxy::new(voice, desk, settings).serve().await
}

fn begun(
    doors: &Doors,
    household: &Rc<Household>,
    request: &InitializeEncryptKeyProxyRequest,
) -> EncryptKeyProxyInterface {
    let voice = Voice {
        host: household.host().clone(),
        id: request.id,
    };
    let duty = household.keys.duty(&request.encryption);
    let counter = Counter::open(voice, &household.network, duty);
    let interface = EncryptKeyProxyInterface {
        locality: household.locality.clone(),
        id: request.id,
        wait_failure: doors.at(counter.first),
    };
    let post = Post {
        role: Role::EncryptKeyProxy,
        id: request.id,
    };
    post.begin(household);
    let shown = [
        ("recruited.waitFailure", interface.wait_failure.clone()),
        ("recruited.haltEncryptKeyProxy", interface.halt()),
        (
            "recruited.getBaseCipherKeysByIds",
            interface.get_keys_by_ids(),
        ),
        (
            "recruited.getLatestBaseCipherKeys",
            interface.get_latest_keys(),
        ),
        (
            "recruited.getLatestBlobMetadata",
            interface.get_latest_blob_metadata(),
        ),
        ("recruited.getHealthStatus", interface.get_health()),
    ];
    shown
        .iter()
        .for_each(|(name, stream)| post.show(household.host(), name, stream));
    household.key_proxy.set(Some(interface.clone()));
    post.employ(household, serve(household.clone(), counter).boxed_local());
    interface
}

pub fn recruit(doors: &Doors, asked: Asked<InitializeEncryptKeyProxyRequest>) {
    let Asked { request, caller } = asked;
    let household = doors.0.clone();
    let seated = household.key_proxy.get();
    let interface = seated.unwrap_or_else(|| begun(doors, &household, &request));
    let received = Event::info(c"EncryptKeyProxyReceived")
        .about([request.id.first, request.id.second])
        .detail(c"EncryptKeyProxyId", interface.id.abbreviated());
    household.host().report(received);
    caller.answer(Ok(interface));
}
