use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::{Buf, Bytes};
use crustacean_coordination::{
    leader::{Leader, Route, change_of},
    poll::Poll,
};
use crustacean_core::error::ErrorCode;
use crustacean_native_client::monitoring::{
    Election, Electorate, Follower, Nomination, follow_leader, watch_election,
};
use crustacean_native_network::{
    cluster::{Cluster, well_known},
    service::{Answered, Place, Remote},
    socket::wire::contact,
    station::Native,
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Hosted, Operation},
    priority::Priority,
};
use crustacean_transport::station::Station;
use crustacean_wire::{
    interface::{
        cluster::ClusterControllerClientInterface,
        coordination::{ClientDbInfo, ClientInfoRequest, GetLeaderRequest},
    },
    packet::decode,
};
use futures::{FutureExt, TryFutureExt, future::pending};

use crate::{
    audience::{Elected, Foyer, Notice},
    translation::{leader, uid},
};

const NOMINEE: u64 = 3;
const RETRY: f64 = 0.1;
const LONGEST_AGE: f64 = 30.0;
const VERSION: usize = 8;

type Answers<T> = Rc<RefCell<Vec<Option<T>>>>;

struct Ballots {
    key: Bytes,
    places: Vec<Place>,
    nominees: RefCell<Vec<Option<Leader>>>,
    answers: Answers<Leader>,
    foyer: Rc<Foyer>,
}

#[derive(Clone)]
pub struct Nominees(Rc<Ballots>);

impl Nominees {
    pub fn of(cluster: &Cluster, foyer: &Rc<Foyer>) -> Self {
        let coordinators = cluster.coordinators.iter();
        let places: Vec<Place> = coordinators
            .map(|address| well_known(*address, NOMINEE))
            .collect();
        Self(Rc::new(Ballots {
            key: Bytes::from(cluster.key.clone()),
            nominees: RefCell::new(vec![None; places.len()]),
            answers: Rc::new(RefCell::new(vec![None; places.len()])),
            places,
            foyer: foyer.clone(),
        }))
    }

    pub async fn watch(self) -> Result<(), Fault> {
        watch_election(self).await
    }
}

impl Hosted for Nominees {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.foyer.network.station()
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
        let host = self.host().clone();
        async move {
            let network = &ballots.foyer.network;
            let remote: Remote<GetLeaderRequest> = Remote::at(network, ballots.places[coordinator]);
            let known = change_of(ballots.nominees.borrow()[coordinator].as_ref());
            let ask = || {
                remote.ask(|reply| GetLeaderRequest {
                    key: ballots.key.clone(),
                    known_leader: uid(known),
                    reply,
                })
            };
            let mut answer = ask().await;
            while answer.is_err() {
                host.pause_about(RETRY, Priority::COORDINATION_REPLY)
                    .await?;
                answer = ask().await;
            }
            let nominee = answer?.leader.map(leader);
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
        let foyer = &self.0.foyer;
        Ok(match Poll::of(&self.0.nominees.borrow()) {
            Poll::Nobody => Election::Undecided,
            Poll::Forwarded(leader) => {
                foyer.redirect(self.host().random_id(), &leader.information);
                foyer.leader.set(Some(Elected(leader)));
                Election::Forwarded
            }
            Poll::Favourite(leader) | Poll::Elected(leader) => {
                if !leader.information.is_empty() {
                    foyer.leader.set(Some(Elected(leader)));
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

struct Trail {
    foyer: Rc<Foyer>,
    answer: RefCell<Option<Answered<ClientDbInfo>>>,
    renewed: Cell<f64>,
}

#[derive(Clone)]
pub struct Follow(Rc<Trail>);

impl Follow {
    pub fn new(foyer: &Rc<Foyer>) -> Self {
        Self(Rc::new(Trail {
            foyer: foyer.clone(),
            answer: RefCell::default(),
            renewed: Cell::default(),
        }))
    }

    pub async fn follow(self) -> Result<(), Fault> {
        follow_leader(self, LONGEST_AGE).await.map(drop)
    }

    fn controller(&self) -> Option<Place> {
        let Elected(leader) = self.0.foyer.leader.get()?;
        let mut information = leader.information;
        information.advance(VERSION.min(information.len()));
        let interface: ClusterControllerClientInterface = decode(information).ok()?;
        let endpoint = interface.client.open_database.endpoint;
        Some(Place {
            contact: contact(endpoint.addresses),
            token: endpoint.token,
        })
    }
}

impl Hosted for Follow {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.foyer.network.station()
    }
}

impl Follower for Follow {
    fn is_led(&self) -> bool {
        self.controller().is_some()
    }

    fn leader_changed(&self) -> Operation<()> {
        self.0.foyer.leader.next_change().boxed_local()
    }

    fn renew_request(&self) {
        self.0.renewed.set(self.now());
    }

    fn reuse_request(&self) {}

    fn ask(&self) -> Operation<()> {
        let trail = self.0.clone();
        let known = trail.foyer.notice.get().map(|notice| notice.id);
        let asked = self.controller().map(|place| async move {
            let remote: Remote<ClientInfoRequest> = Remote::at(&trail.foyer.network, place);
            let answered = remote.inquire(|reply| ClientInfoRequest {
                clients: 1,
                issues: Vec::new(),
                versions: Vec::new(),
                protocols: Vec::new(),
                known_client_info: known.unwrap_or_default(),
                reply,
            });
            let answered = answered
                .or_else(|fault| async move {
                    match fault.code {
                        ErrorCode::BROKEN_PROMISE | ErrorCode::REQUEST_MAYBE_DELIVERED => {
                            pending().await
                        }
                        _ => Err(fault),
                    }
                })
                .await?;
            trail.answer.replace(Some(answered));
            Ok(())
        });
        asked.map_or(pending().boxed_local(), FutureExt::boxed_local)
    }

    fn adopt(&self) {
        if let Some(Answered { answer, message }) = self.0.answer.take() {
            self.report(
                Event::info(c"GetClientInfoFromLeaderGotClientInfo")
                    .unnamed()
                    .detail(c"ClientID", answer.id.abbreviated()),
            );
            self.0.foyer.notice.set(Some(Notice {
                id: answer.id,
                redirection: answer.forward,
                message,
            }));
        }
    }
}
