use std::{cell::RefCell, rc::Rc};

use bytes::{Buf, Bytes};
use crustacean_coordination::{
    identity::Identity,
    leader::{Leader, Route, change_of},
    poll::Poll,
};
use crustacean_native_client::monitoring::{Election, Electorate, Nomination, watch_election};
use crustacean_native_network::{
    cluster::{Cluster, well_known},
    service::{Place, Remote},
    station::{Native, NativeNetwork},
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Hosted, Operation},
    priority::Priority,
    trigger::Watched,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        cluster::{ClusterControllerClientInterface, ClusterInterface},
        coordination::{GetLeaderRequest, LeaderInfo},
    },
    packet::decode,
    uid::Uid,
};
use futures::{FutureExt, future::pending};

use crate::record::parsed;

pub const NOMINEE: u64 = 3;
const RETRY: f64 = 0.1;
const VERSION: usize = 8;

#[derive(Clone, Debug)]
pub struct Elected(pub Leader);

impl PartialEq for Elected {
    fn eq(&self, Self(other): &Self) -> bool {
        self.0.change == other.change && self.0.information == other.information
    }
}

impl Elected {
    pub fn information(&self) -> Bytes {
        let mut information = self.0.information.clone();
        information.advance(VERSION.min(information.len()));
        information
    }

    pub fn controller(&self) -> Option<ClusterInterface> {
        let interface: ClusterControllerClientInterface = decode(self.information()).ok()?;
        Some(interface.client)
    }
}

pub type Leadership = Rc<Watched<Option<Elected>>>;

pub fn identity(Uid { first, second }: Uid) -> Identity {
    Identity { first, second }
}

pub fn uid(Identity { first, second }: Identity) -> Uid {
    Uid { first, second }
}

pub fn leader(info: LeaderInfo) -> Leader {
    Leader {
        change: identity(info.change_id),
        information: info.serialized_info,
        route: match info.forward {
            Flag::On => Route::Elsewhere,
            Flag::Off => Route::Here,
        },
    }
}

struct Ballots {
    network: NativeNetwork,
    key: Bytes,
    places: Vec<Place>,
    nominees: RefCell<Vec<Option<Leader>>>,
    answers: RefCell<Vec<Option<Leader>>>,
    leadership: Leadership,
}

#[derive(Clone)]
struct Nominees(Rc<Ballots>);

impl Hosted for Nominees {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.network.station()
    }
}

fn is_same(first: &Option<Leader>, second: &Option<Leader>) -> bool {
    first.clone().map(Elected) == second.clone().map(Elected)
}

impl Electorate for Nominees {
    fn coordinators(&self) -> usize {
        self.0.places.len()
    }

    fn ask(&self, coordinator: usize) -> Operation<()> {
        let ballots = self.0.clone();
        async move {
            let known = change_of(ballots.nominees.borrow()[coordinator].as_ref());
            let place = ballots.places[coordinator];
            let nominee =
                nominee_of(&ballots.network, place, ballots.key.clone(), uid(known)).await?;
            ballots.answers.borrow_mut()[coordinator] = nominee;
            Ok(())
        }
        .boxed_local()
    }

    fn adopt(&self, coordinator: usize) -> Nomination {
        let answer = self.0.answers.borrow()[coordinator].clone();
        let nominee = &mut self.0.nominees.borrow_mut()[coordinator];
        let is_known = is_same(&answer, nominee);
        let is_elsewhere = answer
            .as_ref()
            .is_some_and(|leader| leader.route == Route::Elsewhere);
        *nominee = answer;
        match (is_known, is_elsewhere) {
            (true, _) => Nomination::Unchanged,
            (false, true) => Nomination::Forwarded,
            (false, false) => Nomination::Changed,
        }
    }

    fn companion(&self) -> Option<Operation<()>> {
        None
    }

    fn judge(&self) -> Result<Election, Fault> {
        let leadership = &self.0.leadership;
        Ok(match Poll::of(&self.0.nominees.borrow()) {
            Poll::Nobody => Election::Undecided,
            Poll::Forwarded(leader) => {
                leadership.set(Some(Elected(leader)));
                Election::Forwarded
            }
            Poll::Favourite(leader) | Poll::Elected(leader) => {
                if !leader.information.is_empty() {
                    leadership.set(Some(Elected(leader)));
                }
                Election::Undecided
            }
        })
    }

    fn keep_connection(&self) -> Option<Operation<()>> {
        None
    }

    fn proclaim(&self) {}
}

pub async fn nominee_of(
    network: &NativeNetwork,
    place: Place,
    key: Bytes,
    known: Uid,
) -> Result<Option<Leader>, Fault> {
    let remote: Remote<GetLeaderRequest> = Remote::at(network, place);
    let ask = || {
        remote.attempt(|reply| GetLeaderRequest {
            key: key.clone(),
            known_leader: known,
            reply,
        })
    };
    let mut answer = ask().await;
    while answer.is_err() {
        let host = network.station();
        host.pause_about(RETRY, Priority::COORDINATION_REPLY)
            .await?;
        answer = ask().await;
    }
    answer.map(|nomination| nomination.leader.map(leader))
}

pub async fn watch(
    network: &NativeNetwork,
    cluster: &Cluster,
    leadership: &Leadership,
) -> Result<Bytes, Fault> {
    let places = cluster.coordinators.iter();
    let places: Vec<Place> = places
        .map(|address| well_known(*address, NOMINEE))
        .collect();
    let nominees = Nominees(Rc::new(Ballots {
        network: network.clone(),
        key: cluster.key.clone().into(),
        nominees: RefCell::new(vec![None; places.len()]),
        answers: RefCell::new(vec![None; places.len()]),
        places,
        leadership: leadership.clone(),
    }));
    watch_election(nominees).await?;
    let elected = leadership.get();
    Ok(elected.map_or_else(Bytes::new, |Elected(leader)| leader.information))
}

pub async fn follow(
    network: NativeNetwork,
    cluster: Cluster,
    leadership: Leadership,
) -> Result<(), Fault> {
    let mut cluster = cluster;
    loop {
        let connection = watch(&network, &cluster, &leadership).await?;
        cluster = parsed(&connection)?;
    }
}

pub async fn controller_of(leadership: &Leadership) -> Result<ClusterInterface, Fault> {
    let known = || leadership.get().and_then(|elected| elected.controller());
    let mut controller = known();
    while controller.is_none() {
        leadership.next_change().await?;
        controller = known();
    }
    match controller {
        Some(controller) => Ok(controller),
        None => pending().await,
    }
}
