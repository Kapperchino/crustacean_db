use crustacean_bench::{bench::Bench, dice::Dice, mailbox::Mailbox};
use crustacean_core::version::Version;
use crustacean_grv_proxy::{
    allowance::Limits,
    proxy::TagThrottling,
    ratekeeper::{Detail, Ruling},
    request::{Causality, Facts, Freshness, Refusal, Tagging, Urgency},
    strain::Throttling,
};
use crustacean_ratekeeper::gate::Quota;
use crustacean_runtime::{fault::Fault, host::Host};
use futures::channel::mpsc::{UnboundedSender, unbounded};

use crate::world::{Asked, Epoch, Outcome, Part, World, settings, tag, tagging};

struct Watched {
    facts: Facts,
    committed_before: Version,
    answer: Mailbox<Outcome>,
}

type Inbox = UnboundedSender<Result<Asked, Fault>>;

fn start(world: &std::rc::Rc<World>, throttling: TagThrottling) -> Inbox {
    let proxy = world.start(settings(throttling));
    let (inbox, requests) = unbounded();
    let crew = world.crew.borrow();
    crew.add(proxy.clone().serve(requests));
    crew.add(proxy.keep_lease());
    inbox
}

fn random_facts(dice: &Dice, now: f64) -> Facts {
    Facts {
        urgency: match dice.below(10) {
            0 => Urgency::Immediate,
            1..=3 => Urgency::Batch,
            _ => Urgency::Normal,
        },
        causality: match dice.one_in(3) {
            true => Causality::Risky,
            false => Causality::Strict,
        },
        freshness: match dice.one_in(20) {
            true => Freshness::KnownCommitted,
            false => Freshness::Latest,
        },
        tagging: tagging(dice.below(3)),
        transactions: 1 + dice.below(5) as i64,
        asked_at: now,
        held_for: 0.0,
    }
}

fn ask(world: &World, inbox: &Inbox, facts: Facts) -> Watched {
    let answer = Mailbox::default();
    let committed_before = Version(world.committed.get());
    let request = Asked {
        _token: world.token(Part::Request),
        facts,
        answer: answer.clone(),
        throttled: world.throttled.clone(),
    };
    inbox
        .unbounded_send(Ok(request))
        .unwrap_or_else(|_| panic!("the proxy is listening"));
    Watched {
        facts,
        committed_before,
        answer,
    }
}

fn plain(urgency: Urgency, causality: Causality, now: f64) -> Facts {
    Facts {
        urgency,
        causality,
        freshness: Freshness::Latest,
        tagging: Tagging::Untagged,
        transactions: 1,
        asked_at: now,
        held_for: 0.0,
    }
}

#[test]
fn reads_are_never_older_than_earlier_commits() {
    for seed in 1..=100 {
        let dice = Dice::seeded(seed);
        let bench = Bench::new(dice.clone());
        let world = World::new(bench.clone());
        let throttling = match dice.one_in(2) {
            true => TagThrottling::ByProxy,
            false => TagThrottling::ByClients,
        };
        let inbox = start(&world, throttling);
        let mut watched = Vec::new();
        for _ in 0..300 {
            world
                .committed
                .set(world.committed.get() + dice.below(20) as i64);
            watched.push(ask(&world, &inbox, random_facts(&dice, bench.now())));
            bench.run_for(bench.uniform() * 0.01);
        }
        bench.run_for(5.0);
        let read = watched
            .iter()
            .filter(|request| {
                match Asked::outcome(&request.answer).expect("every request is answered") {
                    Outcome::Read(reading) => {
                        assert!(
                            request.facts.freshness == Freshness::KnownCommitted
                                || reading.version >= request.committed_before,
                            "seed {seed}"
                        );
                        true
                    }
                    Outcome::Refused(Refusal::NoRoom) => false,
                    Outcome::Refused(Refusal::TagThrottled) => panic!("no tag has a quota"),
                    Outcome::Refused(Refusal::BatchThrottled) => {
                        assert_eq!(request.facts.urgency, Urgency::Batch);
                        false
                    }
                }
            })
            .count();
        assert!(read > watched.len() * 8 / 10, "seed {seed}");
        assert!(world.crew.borrow().failure().outcome().is_none());
    }
}

#[test]
fn no_read_is_served_by_an_unconfirmed_epoch() {
    let bench = Bench::new(Dice::seeded(6));
    let world = World::new(bench.clone());
    let inbox = start(&world, TagThrottling::ByClients);
    bench.run_for(1.0);
    let ask_both = || {
        [Causality::Strict, Causality::Risky].map(|causality| {
            ask(
                &world,
                &inbox,
                plain(Urgency::Immediate, causality, bench.now()),
            )
        })
    };
    let served = ask_both();
    bench.run_for(0.2);
    assert!(served.iter().all(|request| matches!(
        Asked::outcome(&request.answer),
        Some(Outcome::Read(_)) | Some(Outcome::Refused(Refusal::NoRoom))
    )));
    world.epoch.set(Epoch::Unreachable);
    bench.run_for(0.2);
    let stranded = ask_both();
    bench.run_for(5.0);
    assert!(
        stranded
            .iter()
            .all(|request| !matches!(Asked::outcome(&request.answer), Some(Outcome::Read(_))))
    );
}

#[test]
fn a_silent_ratekeeper_stops_ordinary_reads() {
    let bench = Bench::new(Dice::seeded(8));
    let world = World::new(bench.clone());
    let inbox = start(&world, TagThrottling::ByClients);
    bench.run_for(20.0);
    let detailed = world
        .usages
        .borrow()
        .iter()
        .filter(|usage| usage.detail == Detail::Everything)
        .count();
    assert!((3..=5).contains(&detailed), "{detailed} detailed reports");
    assert_eq!(world.expirations.get(), 0);
    world.ratekeeper.set(None);
    world.changed.fire();
    bench.run_for(2.0);
    assert_eq!(world.expirations.get(), 1);
    bench.run_for(60.0);
    (0..200).for_each(|_| {
        ask(
            &world,
            &inbox,
            plain(Urgency::Normal, Causality::Strict, bench.now()),
        );
    });
    bench.run_for(2.0);
    let urgent = ask(
        &world,
        &inbox,
        plain(Urgency::Immediate, Causality::Strict, bench.now()),
    );
    bench.run_for(1.0);
    match Asked::outcome(&urgent.answer) {
        Some(Outcome::Read(reading)) => assert_eq!(reading.throttling, Throttling::Everything),
        outcome => panic!("urgent reads are served without a rate, not {outcome:?}"),
    }
}

#[test]
fn batch_reads_are_refused_while_their_rate_is_nothing() {
    let bench = Bench::new(Dice::seeded(10));
    let world = World::new(bench.clone());
    let ruling = world.ratekeeper.get().expect("a ratekeeper rules");
    world.ratekeeper.set(Some(Ruling {
        rates: Limits {
            batch: 0.0,
            ..ruling.rates
        },
        ..ruling
    }));
    let inbox = start(&world, TagThrottling::ByClients);
    bench.run_for(1.0);
    let [batch, normal] = [Urgency::Batch, Urgency::Normal].map(|urgency| {
        ask(
            &world,
            &inbox,
            plain(urgency, Causality::Strict, bench.now()),
        )
    });
    bench.run_for(1.0);
    assert_eq!(
        Asked::outcome(&batch.answer),
        Some(Outcome::Refused(Refusal::BatchThrottled))
    );
    assert!(matches!(
        Asked::outcome(&normal.answer),
        Some(Outcome::Read(_))
    ));
}

#[test]
fn requests_released_by_the_throttler_trade_lanes_as_upstream() {
    let bench = Bench::new(Dice::seeded(3));
    let world = World::new(bench.clone());
    let inbox = start(&world, TagThrottling::ByProxy);
    bench.run_for(1.0);
    let tagged = |urgency| Facts {
        tagging: Tagging::Tagged,
        ..plain(urgency, Causality::Strict, bench.now())
    };
    let asked =
        [Urgency::Normal, Urgency::Batch].map(|urgency| ask(&world, &inbox, tagged(urgency)));
    bench.run_for(1.0);
    assert_eq!(*world.started.borrow(), [Urgency::Batch, Urgency::Normal]);
    assert!(
        asked
            .iter()
            .all(|request| Asked::outcome(&request.answer).is_some())
    );
}

fn throttled(world: &World, inbox: &Inbox, now: f64) -> Watched {
    let facts = Facts {
        tagging: Tagging::Tagged,
        ..plain(Urgency::Normal, Causality::Strict, now)
    };
    ask(world, inbox, facts)
}

fn grant(world: &World, rate: f64) {
    world.quotas.replace(Some(vec![Quota { tag: tag(), rate }]));
}

#[test]
fn a_tag_without_quota_waits_until_it_is_refused() {
    let bench = Bench::new(Dice::seeded(12));
    let world = World::new(bench.clone());
    grant(&world, 0.0);
    let inbox = start(&world, TagThrottling::ByProxy);
    bench.run_for(3.0);
    let refused = throttled(&world, &inbox, bench.now());
    let untagged = ask(
        &world,
        &inbox,
        plain(Urgency::Normal, Causality::Strict, bench.now()),
    );
    bench.run_for(4.0);
    assert_eq!(Asked::outcome(&refused.answer), None);
    assert!(matches!(
        Asked::outcome(&untagged.answer),
        Some(Outcome::Read(_))
    ));
    bench.run_for(2.0);
    ask(
        &world,
        &inbox,
        plain(Urgency::Normal, Causality::Strict, bench.now()),
    );
    bench.run_for(1.0);
    assert_eq!(
        Asked::outcome(&refused.answer),
        Some(Outcome::Refused(Refusal::TagThrottled))
    );
    assert!(matches!(world.throttled.borrow().as_slice(), [waited] if *waited > 5.0));
    world.quotas.replace(Some(Vec::new()));
    bench.run_for(2.0);
    let served = throttled(&world, &inbox, bench.now());
    bench.run_for(1.0);
    assert!(matches!(
        Asked::outcome(&served.answer),
        Some(Outcome::Read(_))
    ));
}

#[test]
fn an_unmentioned_quota_stays_in_force() {
    let bench = Bench::new(Dice::seeded(13));
    let world = World::new(bench.clone());
    grant(&world, 0.0);
    let inbox = start(&world, TagThrottling::ByProxy);
    bench.run_for(3.0);
    world.quotas.replace(None);
    bench.run_for(3.0);
    let waiting = throttled(&world, &inbox, bench.now());
    bench.run_for(4.0);
    assert_eq!(Asked::outcome(&waiting.answer), None);
}

#[test]
fn throttled_requests_live_as_long_as_the_proxy() {
    let bench = Bench::new(Dice::seeded(14));
    let world = World::new(bench.clone());
    grant(&world, 0.0);
    let proxy = world.start(settings(TagThrottling::ByProxy));
    let (inbox, requests) = unbounded();
    world.crew.borrow().add(proxy.clone().serve(requests));
    bench.run_for(3.0);
    throttled(&world, &inbox, bench.now());
    bench.run_for(1.0);
    drop(world.crew.take());
    assert!(world.released.borrow().is_empty());
    drop(proxy);
    assert_eq!(*world.released.borrow(), [Part::Request]);
}

fn strand_a_read(epoch: Epoch) -> std::rc::Rc<World> {
    let bench = Bench::new(Dice::seeded(9));
    let world = World::new(bench.clone());
    let proxy = world.start(settings(TagThrottling::ByClients));
    let (inbox, requests) = unbounded();
    world.crew.borrow().add(proxy.serve(requests));
    bench.run_for(1.0);
    world.epoch.set(epoch);
    ask(
        &world,
        &inbox,
        plain(Urgency::Immediate, Causality::Strict, bench.now()),
    );
    bench.run_for(1.0);
    world
}

#[test]
fn an_ended_epoch_releases_the_inquiry_before_the_request() {
    let world = strand_a_read(Epoch::Ended);
    assert!(world.crew.borrow().failure().outcome().is_some());
    assert_eq!(
        *world.released.borrow(),
        [Part::Confirmation, Part::Inquiry, Part::Request]
    );
}

#[test]
fn a_dismissed_proxy_releases_the_request_before_its_consultation() {
    let world = strand_a_read(Epoch::Unreachable);
    assert!(world.released.borrow().is_empty());
    drop(world.crew.take());
    assert_eq!(
        *world.released.borrow(),
        [Part::Request, Part::Confirmation, Part::Inquiry]
    );
}
