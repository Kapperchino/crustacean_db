use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    rc::Rc,
};

use crustacean_core::{key::KeyRange, version::Version};
use crustacean_resolver::split::{Split, SplitRequest};
use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    trigger::{Trigger, Watched},
};
use futures::future::try_join_all;

use crate::{
    assignment::{Changes, ProxyId},
    layout::{Layout, Move, ResolverId, Route},
};

pub trait Resolver: 'static {
    fn load(&self) -> Operation<i64>;
    fn split(&self, request: &SplitRequest) -> Operation<Split>;
}

#[derive(Clone, Debug)]
pub struct Balance {
    pub interval: f64,
    pub tolerance: i64,
    pub keys: KeyRange,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Load {
    amount: i64,
    resolver: ResolverId,
}

struct Loads(Vec<Load>);

impl Loads {
    fn imbalance(&self, tolerance: i64) -> Option<Imbalance> {
        let lightest = self.0.iter().min()?;
        let heaviest = self.0.iter().max()?;
        let average = self.0.iter().map(|load| load.amount).sum::<i64>() / self.0.len() as i64;
        let surplus = heaviest.amount - average;
        let shortage = average - lightest.amount;
        (heaviest.amount - lightest.amount > tolerance).then_some(Imbalance {
            route: Route {
                from: heaviest.resolver,
                to: lightest.resolver,
            },
            amount: surplus.min(shortage) / 2,
        })
    }
}

struct Imbalance {
    route: Route,
    amount: i64,
}

enum Progress {
    Moving { remaining: i64 },
    Finished,
    Stuck,
}

pub struct Balancer<R> {
    settings: Balance,
    resolvers: RefCell<Vec<Rc<R>>>,
    proxies: RefCell<Vec<ProxyId>>,
    begin: Trigger,
    moves: Watched<Rc<[Move]>>,
    since: Cell<Version>,
    uninformed: RefCell<BTreeSet<ProxyId>>,
}

impl<R: Resolver> Balancer<R> {
    pub fn new(settings: Balance) -> Self {
        Self {
            settings,
            resolvers: RefCell::default(),
            proxies: RefCell::default(),
            begin: Trigger::default(),
            moves: Watched::default(),
            since: Cell::new(Version(-1)),
            uninformed: RefCell::default(),
        }
    }

    pub fn employ(&self, proxies: Vec<ProxyId>, resolvers: Vec<R>) {
        self.proxies.replace(proxies);
        let several = resolvers.len() > 1;
        let dismissed = self
            .resolvers
            .replace(resolvers.into_iter().map(Rc::new).collect());
        drop(dismissed);
        if several {
            self.begin.fire();
        }
    }

    pub fn inform(&self, proxy: ProxyId) -> Option<Changes> {
        let informed = self.uninformed.borrow_mut().remove(&proxy);
        informed.then(|| {
            let changes = Changes {
                moves: self.moves.get(),
                since: self.since.get(),
            };
            if self.uninformed.borrow().is_empty() {
                self.moves.set(Rc::default());
            }
            changes
        })
    }

    pub fn announce(&self, moves: Vec<Move>, since: Version) {
        self.since.set(since);
        self.uninformed
            .borrow_mut()
            .extend(self.proxies.borrow().iter().copied());
        self.moves.set(moves.into());
    }

    pub async fn start(&self) -> Result<Layout, Fault> {
        self.begin.next().await?;
        Ok(Layout::new(self.settings.keys.clone()))
    }

    pub async fn next_moves<H: Host>(
        &self,
        host: &H,
        layout: &mut Layout,
    ) -> Result<Option<Vec<Move>>, Fault> {
        host.pause(self.settings.interval, Priority::RESOLUTION_METRICS)
            .await?;
        while !self.moves.get().is_empty() {
            self.moves.next_change().await?;
        }
        let loads = self.loads().await?;
        let moves = match loads.imbalance(self.settings.tolerance) {
            Some(imbalance) => self.moves_for(host, layout, imbalance).await?,
            None => None,
        };
        moves
            .iter()
            .flatten()
            .for_each(|change| layout.apply(change));
        Ok(moves)
    }

    async fn loads(&self) -> Result<Loads, Fault> {
        let requests: Vec<_> = self
            .resolvers
            .borrow()
            .iter()
            .map(|resolver| resolver.load())
            .collect();
        let amounts = try_join_all(requests.into_iter().rev()).await?;
        Ok(Loads(
            amounts
                .into_iter()
                .rev()
                .enumerate()
                .map(|(index, amount)| Load {
                    amount,
                    resolver: ResolverId(index),
                })
                .collect(),
        ))
    }

    async fn moves_for<H: Host>(
        &self,
        host: &H,
        layout: &Layout,
        imbalance: Imbalance,
    ) -> Result<Option<Vec<Move>>, Fault> {
        let route = imbalance.route;
        let mut moves = Vec::new();
        let mut progress = Progress::Moving {
            remaining: imbalance.amount,
        };
        while let Progress::Moving { remaining } = progress {
            progress = match layout.candidate(route, &moves) {
                None => Progress::Stuck,
                Some(candidate) => {
                    let request = SplitRequest {
                        range: candidate.range.clone(),
                        amount: remaining,
                        edge: candidate.edge,
                    };
                    let split = self.ask(route.from, &request).await?;
                    let range = candidate.cut_at(split.key).map_err(Fault::genuine)?;
                    host.report(
                        Event::info(c"MovingResolutionRange")
                            .by(Reporter::Nobody)
                            .detail(c"Src", route.from.0)
                            .detail(c"Dest", route.to.0)
                            .detail(c"Amount", remaining)
                            .detail(c"StartRange", &candidate.range)
                            .detail(c"MoveRange", &range)
                            .detail(c"Used", split.used)
                            .detail(c"KeyResolverRanges", layout.shards().count()),
                    );
                    let whole = range == candidate.range;
                    moves.push(Move {
                        range,
                        to: route.to,
                    });
                    match remaining - split.used {
                        remaining @ 1.. if whole => Progress::Moving { remaining },
                        _ => Progress::Finished,
                    }
                }
            };
        }
        Ok(match progress {
            Progress::Stuck => None,
            Progress::Moving { .. } | Progress::Finished => Some(moves),
        })
    }

    fn ask(&self, resolver: ResolverId, request: &SplitRequest) -> Operation<Split> {
        let resolver = self.resolvers.borrow()[resolver.0].clone();
        resolver.split(request)
    }
}
