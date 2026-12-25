mod bench;

use std::{collections::BTreeMap, ops::RangeInclusive};

use bench::{Bench, is_near, tag};
use bytes::Bytes;
use crustacean_ratekeeper::{
    counter::BusyTag,
    ledger::TagQuota,
    limit::Urgency,
    quotas::{QuotaKnobs, Quotas},
    smoother::{Smoother, lesser},
    tag::Tag,
    throttler::StorageLoad,
    uid::Uid,
};
use crustacean_runtime::host::Host;

const PAGE: f64 = 4096.0;
const WRITE_COST: f64 = 4.0;
const TARGET_QUEUE: f64 = 800e6;
const SPRING: f64 = 200e6;
const TIMEOUT: f64 = 600.0;
const STABLE_CHECKS: u32 = 10;
const KNOBS: QuotaKnobs = QuotaKnobs {
    cost_folding_time: 10.0,
    count_folding_time: 2.0,
    rate_folding_time: 10.0,
    target_folding_time: 10.0,
    least_rate: 1.0,
    trace_interval: 5.0,
    expire_after: 240,
    most_tags: 10,
    page_size: 4096,
};

#[derive(Clone, Copy)]
enum Access {
    Read,
    Write,
}

#[derive(Clone)]
struct Client {
    tag: Tag,
    rate: f64,
    pages: f64,
    access: Access,
    servers: RangeInclusive<usize>,
    next: f64,
}

impl Client {
    fn new(name: &str, rate: f64, pages: f64) -> Self {
        Self {
            tag: tag(name),
            rate,
            pages,
            access: Access::Read,
            servers: 0..=usize::MAX,
            next: 0.0,
        }
    }

    fn writing(self) -> Self {
        Self {
            access: Access::Write,
            ..self
        }
    }

    fn using(self, servers: RangeInclusive<usize>) -> Self {
        Self { servers, ..self }
    }
}

struct Server {
    capacity: f64,
    reads: BTreeMap<Vec<u8>, Smoother>,
    writes: BTreeMap<Vec<u8>, Smoother>,
}

fn rates(costs: &BTreeMap<Vec<u8>, Smoother>, now: f64) -> Vec<BusyTag> {
    costs
        .iter()
        .map(|(name, cost)| BusyTag {
            tag: tag(name),
            rate: cost.rate(now),
            busyness: 0.0,
        })
        .collect()
}

struct Model {
    bench: Bench,
    quotas: Quotas<Bench>,
    servers: Vec<Server>,
    clients: Vec<Client>,
    observed: f64,
}

#[derive(Clone, Copy)]
enum Expected {
    Target(&'static str, Option<f64>),
    ClientLimit(&'static str, f64),
    BusyTags(u32),
}

impl Model {
    fn new(servers: usize, capacity: f64, spared_zones: usize) -> Self {
        let bench = Bench::default();
        Self {
            quotas: Quotas::new(bench.clone(), KNOBS, spared_zones),
            bench,
            servers: (0..servers)
                .map(|_| Server {
                    capacity,
                    reads: BTreeMap::new(),
                    writes: BTreeMap::new(),
                })
                .collect(),
            clients: Vec::new(),
            observed: 0.0,
        }
    }

    fn with_quota(mut self, name: &str, reserved_pages: f64, total_pages: f64) -> Self {
        self.set_quota(name, reserved_pages, total_pages);
        self
    }

    fn with(mut self, client: Client) -> Self {
        self.start(client);
        self
    }

    fn set_quota(&mut self, name: &str, reserved_pages: f64, total_pages: f64) {
        self.quotas.set_quota(
            &tag(name),
            Some(TagQuota {
                reserved: (reserved_pages * PAGE) as i64,
                total: (total_pages * PAGE) as i64,
            }),
        );
    }

    fn client_limit(&mut self, tag: &Tag) -> Option<f64> {
        self.quotas
            .client_limits()
            .into_iter()
            .find(|client| client.tag == *tag)
            .map(|client| client.limits[&Urgency::Default].rate)
    }

    fn start(&mut self, client: Client) {
        let next = self.next_turn(&client);
        self.clients.push(Client { next, ..client });
    }

    fn next_turn(&mut self, client: &Client) -> f64 {
        let rate = self
            .client_limit(&client.tag)
            .map_or(client.rate, |limit| lesser(client.rate, limit));
        self.bench.now() + 1.0 / rate
    }

    fn run_client(&mut self, place: usize) {
        let client = self.clients[place].clone();
        let now = self.bench.now();
        let used = client.servers.clone().take(self.servers.len()).count();
        let cost = PAGE
            * (client.pages / used as f64)
            * match client.access {
                Access::Read => 1.0,
                Access::Write => WRITE_COST,
            };
        self.servers
            .iter_mut()
            .enumerate()
            .filter(|(server, _)| client.servers.contains(server))
            .for_each(|(_, server)| {
                let costs = match client.access {
                    Access::Read => &mut server.reads,
                    Access::Write => &mut server.writes,
                };
                costs
                    .entry(client.tag.as_bytes().to_vec())
                    .or_insert_with(|| Smoother::new(KNOBS.cost_folding_time))
                    .add(cost, now);
            });
        self.quotas.add_requests(&client.tag, 1);
        self.clients[place].next = self.next_turn(&client);
    }

    fn observe(&mut self) {
        let now = self.bench.now();
        self.servers.iter().enumerate().for_each(|(place, server)| {
            let (reads, writes) = (rates(&server.reads, now), rates(&server.writes, now));
            let total: f64 = reads.iter().chain(&writes).map(|busy| busy.rate).sum();
            let queue = (total / (server.capacity * PAGE) * TARGET_QUEUE) as i64;
            let excess = lesser(2.0, (queue as f64 - TARGET_QUEUE + SPRING) / SPRING);
            let zone = Bytes::from(place.to_string());
            self.quotas.observe(&StorageLoad {
                id: Uid([place as u64; 2]),
                zone: Some(&zone),
                queue,
                lag: 0,
                sustainable: (excess > 0.0).then(|| 1.0 / excess),
                reads: &reads,
                writes: &writes,
            });
        });
    }

    fn advance(&mut self) {
        let tick = self.observed + 1.0;
        let next = self
            .clients
            .iter()
            .enumerate()
            .min_by(|(_, first), (_, second)| first.next.total_cmp(&second.next))
            .map(|(place, client)| (place, client.next))
            .filter(|(_, next)| *next < tick);
        match next {
            Some((place, time)) => {
                self.bench.move_to(time);
                self.run_client(place);
            }
            None => {
                self.bench.move_to(tick);
                self.observed = tick;
                self.observe();
            }
        }
    }

    fn run_until(&mut self, time: f64) {
        while self.observed < time {
            self.advance();
        }
    }

    fn meets(&mut self, expected: Expected) -> bool {
        match expected {
            Expected::Target(name, desired) => {
                let rate = self
                    .quotas
                    .proxy_rates(1)
                    .into_iter()
                    .find(|quota| quota.tag == tag(name))
                    .map(|quota| quota.rate);
                match (rate, desired) {
                    (Some(rate), Some(desired)) => is_near(rate, desired),
                    (rate, desired) => rate.is_none() && desired.is_none(),
                }
            }
            Expected::ClientLimit(name, desired) => self
                .client_limit(&tag(name))
                .is_some_and(|rate| is_near(rate, desired)),
            Expected::BusyTags(count) => self.quotas.busy_tags() == count,
        }
    }

    fn settles_at(&mut self, expected: &[Expected]) {
        let (deadline, mut met) = (self.observed + TIMEOUT, 0);
        while met < STABLE_CHECKS {
            self.run_until(self.observed + 1.0);
            assert!(self.observed <= deadline, "the rates settle in time");
            met = match expected.iter().all(|expected| self.meets(*expected)) {
                true => met + 1,
                false => 0,
            };
        }
    }
}

#[test]
fn a_tag_is_held_to_its_total_quota() {
    Model::new(10, 100.0, 0)
        .with_quota("sample", 0.0, 100.0)
        .with(Client::new("sample", 5.0, 6.0))
        .settles_at(&[Expected::Target("sample", Some(100.0 / 6.0))]);
}

#[test]
fn writes_cost_more_than_reads() {
    Model::new(10, 100.0, 0)
        .with_quota("sample", 0.0, 100.0)
        .with(Client::new("sample", 5.0, 6.0).writing())
        .settles_at(&[Expected::Target("sample", Some(100.0 / (6.0 * WRITE_COST)))]);
}

#[test]
fn each_tag_has_its_own_quota() {
    Model::new(10, 100.0, 0)
        .with_quota("first", 0.0, 100.0)
        .with_quota("second", 0.0, 100.0)
        .with(Client::new("first", 5.0, 6.0))
        .with(Client::new("second", 5.0, 6.0))
        .settles_at(&[
            Expected::Target("first", Some(100.0 / 6.0)),
            Expected::Target("second", Some(100.0 / 6.0)),
        ]);
}

#[test]
fn a_client_above_the_quota_is_limited() {
    Model::new(10, 100.0, 0)
        .with_quota("sample", 0.0, 100.0)
        .with(Client::new("sample", 20.0, 10.0))
        .settles_at(&[Expected::Target("sample", Some(10.0))]);
}

#[test]
fn clients_below_the_quota_may_each_reach_it() {
    Model::new(10, 100.0, 0)
        .with_quota("sample", 0.0, 100.0)
        .with(Client::new("sample", 5.0, 6.0))
        .with(Client::new("sample", 5.0, 6.0))
        .settles_at(&[
            Expected::Target("sample", Some(100.0 / 6.0)),
            Expected::ClientLimit("sample", 100.0 / 6.0),
        ]);
}

#[test]
fn equal_clients_share_the_quota_equally() {
    Model::new(10, 100.0, 0)
        .with_quota("sample", 0.0, 100.0)
        .with(Client::new("sample", 20.0, 10.0))
        .with(Client::new("sample", 20.0, 10.0))
        .settles_at(&[
            Expected::Target("sample", Some(10.0)),
            Expected::ClientLimit("sample", 5.0),
        ]);
}

#[test]
fn a_modest_client_leaves_its_share_to_the_others() {
    Model::new(10, 100.0, 0)
        .with_quota("sample", 0.0, 100.0)
        .with(Client::new("sample", 5.0, 5.0))
        .with(Client::new("sample", 25.0, 5.0))
        .settles_at(&[
            Expected::Target("sample", Some(20.0)),
            Expected::ClientLimit("sample", 15.0),
        ]);
}

#[test]
fn a_changed_quota_moves_the_target() {
    let mut model = Model::new(10, 100.0, 0)
        .with_quota("sample", 0.0, 100.0)
        .with(Client::new("sample", 5.0, 6.0));
    model.settles_at(&[Expected::Target("sample", Some(100.0 / 6.0))]);
    model.set_quota("sample", 0.0, 50.0);
    model.settles_at(&[Expected::Target("sample", Some(50.0 / 6.0))]);
}

#[test]
fn a_removed_quota_lifts_the_limit() {
    let mut model = Model::new(10, 100.0, 0)
        .with_quota("sample", 0.0, 100.0)
        .with(Client::new("sample", 5.0, 6.0));
    model.settles_at(&[Expected::Target("sample", Some(100.0 / 6.0))]);
    model.quotas.set_quota(&tag("sample"), None);
    model.settles_at(&[Expected::Target("sample", None)]);
}

#[test]
fn saturated_servers_limit_the_target() {
    Model::new(10, 5.0, 0)
        .with_quota("sample", 0.0, 100.0)
        .with(Client::new("sample", 10.0, 6.0))
        .settles_at(&[
            Expected::Target("sample", Some(50.0 / 6.0)),
            Expected::BusyTags(1),
        ]);
}

#[test]
fn saturated_servers_are_shared_in_proportion_to_the_quotas() {
    Model::new(10, 5.0, 0)
        .with_quota("first", 0.0, 50.0)
        .with_quota("second", 0.0, 100.0)
        .with(Client::new("first", 10.0, 6.0))
        .with(Client::new("second", 10.0, 6.0))
        .settles_at(&[
            Expected::Target("first", Some(50.0 / 6.0 / 3.0)),
            Expected::Target("second", Some(2.0 * 50.0 / 6.0 / 3.0)),
            Expected::BusyTags(2),
        ]);
}

#[test]
fn the_busiest_server_limits_every_tag_that_uses_it() {
    Model::new(3, 50.0, 0)
        .with_quota("first", 0.0, 100.0)
        .with_quota("second", 0.0, 100.0)
        .with(Client::new("first", 10.0, 6.0).using(0..=1))
        .with(Client::new("second", 10.0, 6.0).using(1..=2))
        .settles_at(&[
            Expected::Target("first", Some(50.0 / 6.0)),
            Expected::Target("second", Some(50.0 / 6.0)),
            Expected::BusyTags(2),
        ]);
}

#[test]
fn tags_on_separate_servers_are_limited_separately() {
    Model::new(3, 50.0, 0)
        .with_quota("first", 0.0, 100.0)
        .with_quota("second", 0.0, 100.0)
        .with(Client::new("first", 10.0, 6.0).using(0..=0))
        .with(Client::new("second", 10.0, 6.0).using(1..=2))
        .settles_at(&[
            Expected::Target("first", Some(50.0 / 6.0)),
            Expected::Target("second", Some(100.0 / 6.0)),
            Expected::BusyTags(1),
        ]);
}

#[test]
fn a_reserved_quota_holds_on_saturated_servers() {
    Model::new(10, 5.0, 0)
        .with_quota("sample", 70.0, 100.0)
        .with(Client::new("sample", 10.0, 6.0))
        .settles_at(&[Expected::Target("sample", Some(70.0 / 6.0))]);
}

#[test]
fn the_worst_zone_is_spared() {
    let mut model = Model::new(10, 100.0, 1)
        .with_quota("sample", 0.0, 100.0)
        .with(Client::new("sample", 5.0, 6.0));
    model.servers[0].capacity = 1.0;
    model.settles_at(&[Expected::Target("sample", Some(100.0 / 6.0))]);
    model.servers[1].capacity = 1.0;
    model.settles_at(&[Expected::Target("sample", Some(10.0 / 6.0))]);
}

#[test]
fn a_tag_expires_after_its_last_transaction() {
    let mut model = Model::new(10, 5.0, 0).with(Client::new("sample", 10.0, 6.0));
    model.run_until(60.0);
    model.quotas.forget_idle_tags();
    assert_eq!(model.quotas.tracked(), 1);
    model.bench.move_to(60.0 + KNOBS.expire_after as f64 + 1.0);
    model.quotas.forget_idle_tags();
    assert_eq!(model.quotas.tracked(), 0);
}

#[test]
fn a_limited_number_of_tags_is_tracked() {
    let mut model = (0..2 * KNOBS.most_tags).fold(Model::new(10, 5.0, 0), |model, number| {
        model.with(Client::new(&format!("tag {number}"), 1.0, 6.0))
    });
    model.run_until(60.0);
    assert_eq!(model.quotas.tracked(), KNOBS.most_tags as usize);
    assert!(model.bench.reported(c"GlobalTagThrottler_IgnoringRequests") > 0);
}

#[test]
fn the_quotas_of_a_new_listing_replace_the_old_ones() {
    let mut quotas = Quotas::new(Bench::default(), KNOBS, 0);
    let quota = TagQuota {
        reserved: 0,
        total: 1,
    };
    quotas.adopt(&[(tag("first"), quota), (tag("second"), quota)]);
    quotas.adopt(&[(tag("second"), quota)]);
    assert_eq!((quotas.tracked(), quotas.limited()), (2, 1));
    assert_eq!(quotas.revision(), 2);
}
