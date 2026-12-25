use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_resolver::split::{Edge, Split, SplitRequest};
use crustacean_runtime::{host::Operation, promise::Promised, tasks::TaskId};
use crustacean_sequencer::{
    assignment::ProxyId,
    balancer::{Balance, Balancer, Resolver},
    layout::{Layout, Move, ResolverId},
};
use futures::FutureExt;

const TOLERANCE: i64 = 200;

#[derive(Clone)]
struct Workload {
    weights: Rc<BTreeMap<Bytes, i64>>,
    layout: Rc<RefCell<Layout>>,
}

impl Workload {
    fn new(dice: &Dice) -> Self {
        Self {
            weights: Rc::new(
                (0..200_u8)
                    .map(|key| (Bytes::from(vec![key]), dice.below(100) as i64))
                    .collect(),
            ),
            layout: Rc::new(RefCell::new(Layout::new(KeyRange::everything()))),
        }
    }

    fn weight(&self, range: &KeyRange) -> i64 {
        self.weights
            .range(range.begin().clone()..range.end().clone())
            .map(|(_, weight)| weight)
            .sum()
    }

    fn load(&self, resolver: ResolverId) -> i64 {
        self.layout
            .borrow()
            .shards()
            .filter(|shard| shard.value == resolver)
            .map(|shard| self.weight(&shard.range))
            .sum()
    }

    fn cut(&self, request: &SplitRequest) -> Bytes {
        let keys: Vec<Bytes> = self
            .weights
            .range(request.range.begin().clone()..request.range.end().clone())
            .map(|(key, _)| key.clone())
            .chain([request.range.end().clone()])
            .collect();
        let reached = |key: &Bytes| self.weight(&request.taken(key)) >= request.amount;
        let found = match request.edge {
            Edge::Front => keys.iter().find(|key| reached(key)),
            Edge::Back => keys.iter().rev().find(|key| reached(key)),
        };
        found.cloned().unwrap_or(match request.edge {
            Edge::Front => request.range.end().clone(),
            Edge::Back => request.range.begin().clone(),
        })
    }
}

struct Station {
    workload: Workload,
    id: ResolverId,
}

impl Resolver for Station {
    fn load(&self) -> Operation<i64> {
        Promised::settled(Ok(self.workload.load(self.id))).boxed_local()
    }

    fn split(&self, request: &SplitRequest) -> Operation<Split> {
        let key = self.workload.cut(request);
        let used = self.workload.weight(&request.taken(&key));
        Promised::settled(Ok(Split { key, used })).boxed_local()
    }
}

#[test]
fn moves_even_out_the_load_and_reach_every_proxy_once() {
    for seed in 1..=100 {
        let dice = Dice::seeded(seed);
        let bench = Bench::new(dice.clone());
        let workload = Workload::new(&dice);
        let count = 2 + dice.below(4) as usize;
        let balancer = Rc::new(Balancer::new(Balance {
            interval: 0.2,
            tolerance: TOLERANCE,
            keys: KeyRange::everything(),
        }));
        let announced: Rc<RefCell<Vec<Vec<Move>>>> = Rc::default();
        let (planning, host, log) = (balancer.clone(), bench.clone(), announced.clone());
        TaskId::detach(Box::pin(async move {
            let mut layout = planning.start().await.expect("the balancer starts");
            loop {
                let moves = planning
                    .next_moves(&host, &mut layout)
                    .await
                    .expect("planning never fails");
                if let Some(moves) = moves {
                    log.borrow_mut().push(moves.clone());
                    let since = Version(log.borrow().len() as i64);
                    planning.announce(moves, since);
                }
            }
        }));
        let proxies: Vec<_> = (0..3).map(|index| ProxyId([seed, index])).collect();
        balancer.employ(
            proxies.clone(),
            (0..count)
                .map(|index| Station {
                    workload: workload.clone(),
                    id: ResolverId(index),
                })
                .collect(),
        );
        for _ in 0..200 {
            bench.run_for(0.2);
            let round = announced.borrow().len();
            let changes: Vec<_> = proxies
                .iter()
                .filter_map(|proxy| balancer.inform(*proxy))
                .collect();
            if let Some(change) = changes.first() {
                assert_eq!(changes.len(), proxies.len());
                assert!(changes.iter().all(|other| other == change));
                assert_eq!(change.since, Version(round as i64));
                assert_eq!(change.moves.to_vec(), announced.borrow()[round - 1]);
                change
                    .moves
                    .iter()
                    .for_each(|change| workload.layout.borrow_mut().apply(change));
            }
            assert!(
                proxies
                    .iter()
                    .all(|proxy| balancer.inform(*proxy).is_none())
            );
        }
        let loads: Vec<_> = (0..count)
            .map(|index| workload.load(ResolverId(index)))
            .collect();
        let spread = loads.iter().max().unwrap_or(&0) - loads.iter().min().unwrap_or(&0);
        assert!(spread <= TOLERANCE, "seed {seed} leaves loads {loads:?}");
    }
}
