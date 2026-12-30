use crustacean_core::{address::Address, error::ErrorCode};
use crustacean_native_client::race::first;
use crustacean_native_network::{
    cluster::Coordinator,
    peer::NativePeer,
    seat::{Seat, resolve},
};
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};
use crustacean_wire::{greeting::ProtocolVersion, interface::coordination::ProtocolInfoRequest};
use futures::future::{FutureExt, pending, select, select_all};

use crate::database::NativeDatabase;

const PROTOCOL: u64 = 10;
const PATIENCE: f64 = 2.0;

#[derive(Clone, Copy)]
struct Expected(Option<u64>);

#[derive(Clone, Copy, PartialEq, Eq)]
enum News {
    Awaited,
    Told(u64),
    Lost,
}

impl Expected {
    fn surprises(self, version: u64) -> bool {
        let version = ProtocolVersion(version).version();
        self.0
            .is_none_or(|known| ProtocolVersion(known).version() != version)
    }
}

async fn place_of(
    database: &NativeDatabase,
    coordinator: &Coordinator,
) -> Result<Option<Address>, Fault> {
    match (coordinator.address(), coordinator.name()) {
        (Some(address), _) => Ok(Some(address)),
        (None, Some(name)) => Ok(resolve(database.network(), name).await.ok()),
        (None, None) => Err(Fault::genuine(ErrorCode::INTERNAL_ERROR)),
    }
}

async fn answered(
    database: &NativeDatabase,
    coordinator: &Coordinator,
    expected: Expected,
) -> Result<Option<u64>, Fault> {
    let remote = Seat::at(database.network(), coordinator, PROTOCOL);
    match remote.insist(|reply| ProtocolInfoRequest { reply }).await {
        Ok(reply) if expected.surprises(reply.version) => Ok(Some(reply.version)),
        _ => pending().await,
    }
}

fn standing(peer: &NativePeer) -> News {
    match peer.protocol() {
        Some(_) => News::Awaited,
        None => News::Lost,
    }
}

async fn change_of(
    database: &NativeDatabase,
    peer: &NativePeer,
    expected: Expected,
) -> Result<News, Fault> {
    let changed = peer.protocol_changed();
    let known = peer.protocol().map(|version| version.0);
    match known {
        Some(version) if expected.surprises(version) => Ok(News::Told(version)),
        Some(_) => changed.await.map(|()| standing(peer)),
        None => {
            let host = database.host();
            let late = host.pause(PATIENCE, Priority::DEFAULT_DELAY);
            first(changed, late).await.map(|()| standing(peer))
        }
    }
}

async fn greeted(
    database: &NativeDatabase,
    place: Option<Address>,
    expected: Expected,
) -> Result<Option<u64>, Fault> {
    let host = database.host();
    match place.and_then(|place| host.peer(place)) {
        None => {
            host.pause(PATIENCE, Priority::DEFAULT_DELAY).await?;
            Ok(None)
        }
        Some(peer) => {
            let mut news = News::Awaited;
            while news == News::Awaited {
                news = change_of(database, &peer, expected).await?;
            }
            Ok(match news {
                News::Told(version) => Some(version),
                News::Awaited | News::Lost => None,
            })
        }
    }
}

async fn reported(
    database: NativeDatabase,
    coordinator: usize,
    expected: Expected,
) -> Result<u64, Fault> {
    let mut found = None;
    while found.is_none() {
        let coordinators = database.record().cluster().coordinators();
        let coordinator = &coordinators[coordinator % coordinators.len()];
        let place = place_of(&database, coordinator).await?;
        let answered = answered(&database, coordinator, expected).boxed_local();
        let greeted = greeted(&database, place, expected).boxed_local();
        found = select(answered, greeted).await.factor_first().0?;
    }
    found.ok_or(Fault::INTERNAL)
}

pub async fn server_protocol(database: NativeDatabase, known: Option<u64>) -> Result<u64, Fault> {
    let coordinators = database.record().cluster().len();
    let asked = (0..coordinators)
        .map(|place| reported(database.clone(), place, Expected(known)).boxed_local());
    select_all(asked).await.0
}
