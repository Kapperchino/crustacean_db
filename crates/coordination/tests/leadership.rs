mod town;

use std::{
    cell::{Cell, RefCell},
    ffi::{CStr, CString},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_coordination::{
    ask::Ask,
    campaign::{Acquaintance, Ambition, Campaign, CampaignSettings},
    coordinators::Coordinators,
    election::{ElectionRequest, Forward, Inquiry, Lookup, Visit},
    identity::Identity,
    leader::{Leader, Rank, Route},
    movable::forward_all,
    poll::Poll,
    state::{Lag, Slowness},
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    promise::{Promise, Promised},
    tasks::TaskId,
    trigger::Watched,
};
use futures::FutureExt;
use town::{
    Bureau, Cluster, Courier, Desk, Guest, HEARTBEAT, Letter, Mood, POLLING, SLOWEST_LETTER, Town,
    for_each_seed,
};

const MOVED: Fault = Fault::genuine(ErrorCode::COORDINATORS_CHANGED);
const CONNECTION: &str = "test:first@1.0.0.1:1";
const NEXT_CONNECTION: &str = "test:second@1.0.0.2:1";
const CANDIDATES: usize = 5;
const UNREST: f64 = 120.0;
const SETTLED: f64 = 220.0;
const END: f64 = 300.0;
const LONGEST_LAG: f64 = 1.0;
const LONGEST_OVERLAP: f64 = 2.0 * LONGEST_LAG + HEARTBEAT + POLLING + 4.0 * SLOWEST_LETTER;
const SETTINGS: CampaignSettings = CampaignSettings {
    lag: Lag {
        slowness: Slowness::Occasional,
        longest: LONGEST_LAG,
    },
    remote_wait: 5.0,
    unfit_wait: 1.0,
    polling: POLLING,
    heartbeat: HEARTBEAT,
};
const PREFERRED: u8 = 2;
const REMOTE: u8 = 1;
const FIT: u8 = 0;
const UNFIT: u8 = 4;

#[derive(Clone, Debug, PartialEq)]
struct Reign {
    leader: Bytes,
    start: f64,
    end: f64,
}

#[derive(Default)]
struct Annals {
    reigns: RefCell<Vec<Reign>>,
    adopted: RefCell<Vec<Bytes>>,
}

impl Annals {
    fn crown(&self, leader: &Bytes, now: f64) {
        self.reigns.borrow_mut().push(Reign {
            leader: leader.clone(),
            start: now,
            end: f64::INFINITY,
        });
    }

    fn depose(&self, leader: &Bytes, now: f64) {
        self.reigns
            .borrow_mut()
            .iter_mut()
            .filter(|reign| reign.leader == *leader)
            .for_each(|reign| reign.end = reign.end.min(now));
    }

    fn reigning_at(&self, time: f64) -> Vec<Reign> {
        self.reigns
            .borrow()
            .iter()
            .filter(|reign| reign.start <= time && time < reign.end)
            .cloned()
            .collect()
    }

    fn longest_overlap(&self) -> f64 {
        let reigns = self.reigns.borrow();
        let overlap = |one: &Reign, other: &Reign| match one.leader == other.leader {
            true => 0.0,
            false => one.end.min(other.end) - one.start.max(other.start),
        };
        reigns
            .iter()
            .flat_map(|one| reigns.iter().map(move |other| overlap(one, other)))
            .fold(0.0, f64::max)
    }
}

#[derive(Clone)]
struct Citizen {
    town: Town,
    name: Bytes,
    rank: Rc<Watched<Rank>>,
    known: Rc<RefCell<Bytes>>,
    annals: Rc<Annals>,
}

impl Ambition for Citizen {
    fn rank(&self) -> Rank {
        self.rank.get()
    }

    fn next_rank(&self) -> Operation<()> {
        self.rank.next_change().boxed_local()
    }

    fn announce(&self, leader: &Bytes) {
        let before = self.known.replace(leader.clone());
        if *leader == self.name && before != self.name {
            self.annals.crown(leader, self.town.now());
        }
    }

    fn record_name(&self) -> Bytes {
        Bytes::from_static(b"record")
    }

    fn note_connected(&self) {}

    fn adopt(&self, connection: &Bytes) -> Operation<()> {
        self.annals.adopted.borrow_mut().push(connection.clone());
        Promised::settled(Ok(())).boxed_local()
    }
}

impl Citizen {
    fn born(town: &Town, number: usize, rank: Rank, annals: &Rc<Annals>) -> Self {
        Self {
            town: town.clone(),
            name: Bytes::from(format!("citizen {number}")),
            rank: Rc::new(Watched::new(rank)),
            known: Rc::default(),
            annals: annals.clone(),
        }
    }

    fn campaign(&self, cluster: &Cluster) -> impl Future<Output = Result<(), Fault>> + 'static {
        let campaign = Campaign::new(
            cluster.clone(),
            self.clone(),
            SETTINGS,
            Acquaintance::Connected,
        );
        let (citizen, name) = (self.clone(), self.name.clone());
        async move {
            let outcome = campaign.run(name).await;
            citizen.annals.depose(&citizen.name, citizen.town.now());
            citizen.known.replace(Bytes::new());
            outcome
        }
    }

    fn stand(&self, cluster: &Cluster) {
        let (citizen, cluster) = (self.clone(), cluster.clone());
        TaskId::detach(Box::pin(async move {
            loop {
                citizen.campaign(&cluster).await.expect("campaigns end");
            }
        }));
    }

    fn change_rank(&self, until: f64) {
        let citizen = self.clone();
        TaskId::detach(Box::pin(async move {
            while citizen.town.now() < until {
                let wait = citizen.town.wait_up_to(40.0);
                wait.await.expect("time passes");
                citizen.rank.set(some_rank(&citizen.town));
            }
        }));
    }
}

fn some_rank(town: &Town) -> Rank {
    let fitness = [FIT, UNFIT][town.below(2) as usize];
    let region = [PREFERRED, REMOTE][town.below(2) as usize];
    Rank::new(fitness, 0, region)
}

fn elect(seed: u64, desks: usize) -> usize {
    let town = Town::founded(seed, Mood::Mischievous);
    let cluster = town.found_cluster(CONNECTION, desks);
    let annals = Rc::new(Annals::default());
    let citizens = (0..CANDIDATES)
        .map(|number| Citizen::born(&town, number, some_rank(&town), &annals))
        .collect::<Vec<_>>();
    citizens.iter().for_each(|citizen| {
        citizen.stand(&cluster);
        citizen.change_rank(UNREST);
    });
    town.disturb(&cluster, UNREST);
    town.live_until(SETTLED);
    let elected = annals.reigning_at(SETTLED);
    assert_eq!(elected.len(), 1, "seed {seed}: {elected:?}");
    town.live_until(END);
    assert_eq!(annals.reigning_at(END), elected, "seed {seed}");
    let best = citizens.iter().map(|citizen| citizen.rank.get()).min();
    let leader = citizens
        .iter()
        .find(|citizen| citizen.name == elected[0].leader);
    assert_eq!(leader.map(|leader| leader.rank.get()), best, "seed {seed}");
    citizens.iter().for_each(|citizen| {
        assert_eq!(*citizen.known.borrow(), elected[0].leader, "seed {seed}");
    });
    let overlap = annals.longest_overlap();
    assert!(
        overlap <= LONGEST_OVERLAP,
        "seed {seed}: two leaders for {overlap}"
    );
    annals.reigns.borrow().len()
}

#[test]
fn one_leader_remains_and_rivals_overlap_only_briefly() {
    let reigns = std::sync::atomic::AtomicUsize::new(0);
    for_each_seed(1..=200, |seed| {
        let desks = [1, 3, 5][seed as usize % 3];
        reigns.fetch_add(elect(seed, desks), std::sync::atomic::Ordering::Relaxed);
    });
    assert!(reigns.into_inner() > 400);
}

#[test]
fn a_leader_steps_down_when_a_majority_falls_silent() {
    for_each_seed(1..=100, |seed| {
        let town = Town::founded(seed, Mood::Mischievous);
        let cluster = town.found_cluster(CONNECTION, 5);
        let annals = Rc::new(Annals::default());
        let rank = Rank::new(FIT, 0, PREFERRED);
        (0..CANDIDATES).for_each(|number| {
            Citizen::born(&town, number, rank, &annals).stand(&cluster);
        });
        town.live_until(60.0);
        let leader = annals.reigning_at(60.0);
        assert_eq!(leader.len(), 1, "seed {seed}");
        cluster.desks[..2].iter().for_each(Desk::crash);
        town.live_until(80.0);
        assert_eq!(annals.reigning_at(80.0), leader, "seed {seed}");
        cluster.desks[2].crash();
        let deserted = 80.0 + LONGEST_OVERLAP;
        town.live_until(deserted);
        assert!(annals.reigning_at(deserted).is_empty(), "seed {seed}");
        town.live_until(120.0);
        assert!(annals.reigning_at(120.0).is_empty(), "seed {seed}");
        cluster.desks[0].open();
        town.live_until(180.0);
        assert_eq!(annals.reigning_at(180.0).len(), 1, "seed {seed}");
    });
}

#[test]
fn a_resigning_leader_keeps_its_unanswered_heartbeats() {
    let resignations = std::sync::atomic::AtomicUsize::new(0);
    for_each_seed(1..=40, |seed| {
        let town = Town::founded(seed, Mood::Mischievous);
        let cluster = town.found_cluster(CONNECTION, 5);
        let annals = Rc::new(Annals::default());
        Citizen::born(&town, 0, Rank::new(FIT, 0, PREFERRED), &annals).stand(&cluster);
        while annals.reigning_at(town.now()).is_empty() {
            town.live_until(town.now() + 1.0);
        }
        let earlier = town.unanswered_at("LeaderElection", 2).len();
        cluster.desks[..3].iter().for_each(Desk::crash);
        town.live_until(town.now() + LONGEST_OVERLAP);
        let unanswered = town.unanswered_at("LeaderElection", 2).split_off(earlier);
        assert!(unanswered.iter().all(|count| *count > 0), "seed {seed}");
        resignations.fetch_add(unanswered.len(), std::sync::atomic::Ordering::Relaxed);
    });
    assert!(resignations.into_inner() >= 20);
}

#[test]
fn an_accepted_forward_survives_a_crash() {
    for_each_seed(1..=200, |seed| {
        let town = Town::founded(seed, Mood::Calm);
        let cluster = town.found_cluster(CONNECTION, 1);
        let next = Bytes::from_static(NEXT_CONNECTION.as_bytes());
        let told = Rc::new(RefCell::new(None));
        let heard = told.clone();
        TaskId::detach(Box::pin(async move {
            let forwarding = cluster.forward(0, &next);
            forwarding.await.expect("coordinators accept a forward");
            cluster.desks[0].crash();
            cluster.desks[0].open();
            let candidate = Leader {
                change: cluster.fresh_identity(),
                information: Bytes::from_static(b"candidate"),
                route: Route::Here,
            };
            let nominee = cluster.stand(0, &candidate, Identity::NONE, candidate.change);
            *heard.borrow_mut() = nominee.await.expect("coordinators answer");
        }));
        town.live_until(30.0);
        let nominee = told.take().expect("somebody is nominated");
        let expected = (Route::Elsewhere, NEXT_CONNECTION.as_bytes());
        assert_eq!((nominee.route, nominee.information.as_ref()), expected);
    });
}

#[test]
fn only_a_majority_elects_and_any_forward_wins() {
    for_each_seed(1..=300, |seed| {
        let town = Town::founded(seed, Mood::Calm);
        let count = 1 + town.below(7) as usize;
        let ballots = (0..count)
            .map(|_| (town.below(4) > 0).then(|| ballot(&town, town.below(3))))
            .collect::<Vec<_>>();
        let supporters = |favourite: &Leader| {
            let votes = ballots.iter().flatten();
            votes.filter(|vote| vote.is_same_person(favourite)).count()
        };
        let most = ballots.iter().flatten().map(supporters).max();
        match Poll::of(&ballots) {
            Poll::Nobody => assert_eq!(most, None),
            Poll::Elected(leader) => {
                assert_eq!(most, Some(supporters(&leader)));
                assert!(2 * supporters(&leader) > count);
            }
            Poll::Favourite(leader) => {
                assert_eq!(most, Some(supporters(&leader)));
                assert!(2 * supporters(&leader) <= count);
            }
            Poll::Forwarded(leader) => panic!("nobody forwarded, but {leader:?} won"),
        }
        let forward = Leader::elsewhere(Bytes::from_static(NEXT_CONNECTION.as_bytes()));
        let mut forwarded = ballots;
        forwarded[town.below(count as u64) as usize] = Some(forward);
        assert!(matches!(Poll::of(&forwarded), Poll::Forwarded(_)));
    });
}

fn ballot(town: &Town, person: u64) -> Leader {
    let leader = Leader {
        change: Identity {
            first: person,
            second: 1,
        },
        information: Bytes::from(person.to_string()),
        route: Route::Here,
    };
    leader.ranked(some_rank(town))
}

#[test]
fn forwarded_coordinators_send_candidates_to_their_successors() {
    for_each_seed(1..=200, |seed| {
        let town = Town::founded(seed, Mood::Mischievous);
        let cluster = town.found_cluster(CONNECTION, 3);
        let annals = Rc::new(Annals::default());
        let rank = Rank::new(FIT, 0, PREFERRED);
        let departures = Rc::new(RefCell::new(Vec::new()));
        (0..CANDIDATES).for_each(|number| {
            let citizen = Citizen::born(&town, number, rank, &annals);
            let (cluster, departures) = (cluster.clone(), departures.clone());
            TaskId::detach(Box::pin(async move {
                let mut outcome = Ok(());
                while outcome.is_ok() {
                    outcome = citizen.campaign(&cluster).await;
                }
                departures.borrow_mut().push(outcome);
            }));
        });
        town.live_until(60.0);
        assert_eq!(annals.reigning_at(60.0).len(), 1, "seed {seed}");
        assert!(departures.borrow().is_empty(), "seed {seed}");
        let next = Bytes::from_static(NEXT_CONNECTION.as_bytes());
        let forwarding = forward_all(&cluster, &next);
        let forwarded = Rc::new(Cell::new(0));
        let steps = forwarded.clone();
        TaskId::detach(Box::pin(async move {
            forwarding.await.expect("coordinators accept a forward");
            steps.set(1);
        }));
        town.live_until(70.0);
        assert_eq!(forwarded.get(), 1, "seed {seed}");
        cluster.desks.iter().for_each(|desk| {
            desk.crash();
            desk.open();
        });
        town.live_until(140.0);
        assert!(annals.reigning_at(140.0).is_empty(), "seed {seed}");
        assert_eq!(departures.take(), [Err(MOVED); CANDIDATES], "seed {seed}");
        assert_eq!(annals.adopted.take(), vec![next; CANDIDATES]);
    });
}

#[test]
fn a_foreign_cluster_is_reported_with_all_it_told() {
    let town = Town::founded(1, Mood::Calm);
    let cluster = town.found_cluster("test:home@1.0.0.1:1", 1);
    let lookup = || Lookup {
        key: Bytes::from_static(b"other:away"),
        known: Identity::NONE,
    };
    let requests: [ElectionRequest<Bureau>; 4] = [
        ElectionRequest::Visit(Visit {
            lookup: lookup(),
            contacts: (),
            visitor: Guest,
        }),
        ElectionRequest::Inquiry(Inquiry {
            lookup: lookup(),
            contacts: (),
            reply: Courier::reply(Promise::default()),
        }),
        ElectionRequest::Nominee(Ask {
            question: lookup(),
            reply: Courier::reply(Promise::default()),
        }),
        ElectionRequest::Forward(Ask {
            question: Forward {
                key: lookup().key,
                connection: Bytes::from_static(b"other:away@1.0.0.9:1"),
            },
            reply: Courier::reply(Promise::default()),
        }),
    ];
    requests
        .into_iter()
        .for_each(|request| cluster.desks[0].receive(Letter::Election(request)));
    town.live_until(5.0);
    let told: Vec<Vec<CString>> = town
        .take_troubles()
        .iter()
        .map(|event| {
            event
                .details
                .iter()
                .skip(3)
                .map(|detail| detail.name.clone().into_owned())
                .collect()
        })
        .collect();
    assert_eq!(
        told,
        [
            vec![c"IncomingCoordinators"],
            vec![c"ClusterKey", c"IncomingCoordinators"],
            vec![c"ClusterKey"],
            vec![],
        ]
        .map(|names| names.into_iter().map(CStr::to_owned).collect::<Vec<_>>())
    );
}
