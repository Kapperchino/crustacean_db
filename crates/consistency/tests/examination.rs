mod bench;

use std::{cell::Cell, rc::Rc};

use bench::{Bench, LOST, MAYBE_DELIVERED, Node, bytes, rows};
use crustacean_consistency::{
    cluster::{CustomRange, Holding, LargeTeamPolicy, Limits, TwinMode},
    examination::{Itinerary, Reach, Round, Share, Twins, examine},
    halt::Halt,
    inspection::Activity,
    locate::locate,
    pace::Quota,
    page::Row,
    record::ScanRecord,
    replicas::Replication,
    survey::survey,
};
use crustacean_core::key::KeyRange;
use crustacean_runtime::tasks::TaskId;
use futures::FutureExt;

const CONTENTS: [(&str, &str); 5] = [("a", "1"), ("b", "2"), ("c", "3"), ("n", "4"), ("o", "5")];

fn shards() -> Vec<Row> {
    rows(&[("", "12"), ("m", "12"), ("~", "")])
}

fn round(team_size: i64) -> Round {
    Round {
        locations: shards(),
        quota: Quota {
            ceiling: 0,
            target_interval: 60,
            previous_bytes: 0,
        },
        replication: Replication {
            team_size,
            regions: 1,
        },
        share: Share {
            client: 0,
            clients: 1,
            reach: Reach::Alone,
            sample_factor: 1,
        },
        itinerary: Itinerary::InKeyOrder,
        twins: Twins::Included,
    }
}

fn pair() -> Vec<Node> {
    vec![Node::new(1, &CONTENTS), Node::new(2, &CONTENTS)]
}

fn bench(nodes: Vec<Node>) -> Bench {
    Bench::new(Activity::Quiet, nodes, shards())
}

fn examined(bench: &Bench, round: Round) -> Result<i64, Halt> {
    examine(&bench.inspection, round)
        .now_or_never()
        .expect("the examination does not wait")
}

#[test]
fn equal_replicas_pass_and_every_byte_is_counted() {
    let bench = bench(pair());
    assert_eq!(examined(&bench, round(2)), Ok(20));
    assert_eq!(bench.flaws.get(), 0);
    assert_eq!(bench.clock.count("ConsistencyCheck_ShardComplete"), 2);
}

#[test]
fn a_differing_replica_is_an_error_but_the_examination_goes_on() {
    let changed = [("a", "1"), ("b", "9"), ("c", "3"), ("n", "4"), ("o", "5")];
    let bench = bench(vec![Node::new(1, &CONTENTS), Node::new(2, &changed)]);
    assert_eq!(examined(&bench, round(2)), Ok(20));
    assert_eq!(bench.flaws.get(), 1);
    assert_eq!(bench.clock.errors(), 2);
    assert_eq!(bench.clock.count("ConsistencyCheck_DataInconsistent"), 1);
}

#[test]
fn a_replica_of_a_failed_region_abandons_the_examination() {
    let stale = Node::new(2, &CONTENTS[1..]).failed_in("elsewhere");
    let bench = bench(vec![Node::new(1, &CONTENTS), stale]);
    assert_eq!(examined(&bench, round(2)), Err(Halt::Abandoned));
    assert_eq!(bench.flaws.get(), 1);
    assert_eq!(bench.clock.errors(), 0);
}

#[test]
fn a_twin_may_differ_only_when_it_drops_mutations() {
    let twin = Node::new(3, &CONTENTS[1..]).testing();
    let differing = |mode| {
        let bench = bench(pair().into_iter().chain([twin.clone()]).collect());
        bench.town.0.twins.borrow_mut().insert(1, 3);
        bench.town.0.twin_mode.set(mode);
        assert!(examined(&bench, round(2)).is_ok());
        bench.clock.errors()
    };
    assert_eq!(differing(TwinMode::DroppingMutations), 0);
    assert_eq!(differing(TwinMode::Normal), 2);
}

#[test]
fn an_unreachable_replica_fails_only_a_quiet_database() {
    let nodes = || {
        vec![
            Node::new(1, &CONTENTS),
            Node::new(2, &CONTENTS).failing(LOST),
        ]
    };
    let quiet = bench(nodes());
    assert_eq!(examined(&quiet, round(2)), Err(Halt::Abandoned));
    assert_eq!(quiet.flaws.get(), 1);
    let busy = Bench::new(Activity::Busy, nodes(), shards());
    assert_eq!(examined(&busy, round(2)), Ok(10));
    assert_eq!(busy.flaws.get(), 0);
}

#[test]
fn an_unanswered_request_abandons_even_a_busy_database() {
    let lost = Node::new(2, &CONTENTS).failing(MAYBE_DELIVERED);
    let nodes = vec![Node::new(1, &CONTENTS), lost];
    let bench = Bench::new(Activity::Busy, nodes, shards());
    assert_eq!(examined(&bench, round(2)), Err(Halt::Abandoned));
    assert_eq!(bench.flaws.get(), 1);
}

#[test]
fn a_moving_shard_is_read_from_its_destinations() {
    let nodes = vec![Node::new(1, &[]), Node::new(2, &CONTENTS)];
    let bench = Bench::new(Activity::Busy, nodes, shards());
    let moving = Round {
        locations: rows(&[("", "1>2"), ("~", "")]),
        ..round(1)
    };
    assert_eq!(examined(&bench, moving), Ok(10));
    assert_eq!(bench.flaws.get(), 0);
}

#[test]
fn teams_of_the_wrong_size_abandon_the_examination() {
    let bench = bench(pair());
    assert_eq!(examined(&bench, round(3)), Err(Halt::Abandoned));
    assert_eq!(bench.clock.count("IncorrectSizeTeamInfo"), 2);
    assert_eq!(bench.flaws.get(), 1);
}

#[test]
fn a_custom_range_must_cover_the_shards_it_touches() {
    let custom = |begin: &str, end: &str| CustomRange {
        range: KeyRange::new(bytes(begin), bytes(end)).unwrap(),
        replicas: Some(2),
        summary: bytes("replication=2"),
    };
    let checked = |policy, customs| {
        let bench = bench(pair());
        bench.town.0.limits.set(Limits {
            large_teams: policy,
            ..bench.town.0.limits.get()
        });
        bench.town.0.customs.replace(customs);
        examined(&bench, round(2))
    };
    let allowed = LargeTeamPolicy::UpTo(1);
    let aligned = vec![custom("", "m"), custom("m", "~~")];
    assert_eq!(checked(allowed, aligned), Ok(20));
    let crossing = vec![custom("", "g"), custom("g", "~~")];
    assert_eq!(checked(allowed, crossing.clone()), Err(Halt::Abandoned));
    assert_eq!(checked(LargeTeamPolicy::Forbidden, crossing), Ok(20));
}

#[test]
fn each_page_stores_its_last_key_as_the_progress() {
    let bench = bench(pair());
    let record = ScanRecord {
        finished_rounds: 4,
        ..ScanRecord::default()
    };
    bench.town.0.record.replace(Some(record));
    assert!(examined(&bench, round(2)).is_ok());
    let records = bench.town.0.records.borrow();
    let progress: Vec<_> = records
        .iter()
        .map(|record| record.progress.clone())
        .collect();
    assert_eq!(progress, ["b", "c", "o"].map(bytes));
    assert!(records.iter().all(|record| record.finished_rounds == 4));
}

#[test]
fn a_resumed_round_starts_at_the_shard_after_the_progress() {
    let bench = bench(pair());
    let resumed = Round {
        itinerary: Itinerary::ResumedAt(bytes("c")),
        ..round(2)
    };
    assert_eq!(examined(&bench, resumed), Ok(8));
    let queries = bench.town.0.queries.borrow();
    assert!(queries.iter().all(|query| query.begin.key >= bytes("m")));
}

#[test]
fn a_round_describes_its_progress() {
    let bench = Rc::new(Bench::new(Activity::Busy, pair(), shards()));
    bench.town.0.limits.set(Limits {
        large_teams: LargeTeamPolicy::UpTo(1),
        ..bench.town.0.limits.get()
    });
    bench.town.0.customs.replace(vec![CustomRange {
        range: KeyRange::new(bytes(""), bytes("~~")).unwrap(),
        replicas: None,
        summary: bytes("replication=[not set]"),
    }]);
    let quota = Quota {
        ceiling: 1000,
        target_interval: 60,
        previous_bytes: 0,
    };
    let resumed = Round {
        quota,
        itinerary: Itinerary::ResumedAt(bytes("c")),
        ..round(2)
    };
    let shared = bench.clone();
    TaskId::detach(Box::pin(async move {
        assert_eq!(examine(&shared.inspection, resumed).await, Ok(8));
    }));
    bench.clock.advance(1.0);
    let kinds = [
        "RateLimitForThisRound",
        "SkippingRange",
        "CheckCustomReplica",
        "StoringGetFutures",
        "GetKeyValuesStream",
        "FirstValidServer",
        "GetKeyValuesStream",
        "RateLimit",
        "AmountRead",
        "BytesRead",
        "CheckSplits",
        "ReadRange",
        "ShardComplete",
    ];
    let told = bench.clock.latest("ConsistencyCheck_", 100);
    assert_eq!(told, kinds.map(|kind| format!("ConsistencyCheck_{kind}")));
}

#[test]
fn a_shuffled_round_reads_every_shard() {
    let bench = bench(pair());
    let shuffled = Round {
        itinerary: Itinerary::Shuffled(1),
        ..round(2)
    };
    assert_eq!(examined(&bench, shuffled), Ok(20));
    let queries = bench.town.0.queries.borrow();
    assert_eq!(queries[0].begin.key, bytes("m"));
}

#[test]
fn a_failed_read_is_repeated_from_the_same_key() {
    let bench = bench(pair());
    bench.town.0.faults.replace(vec![LOST]);
    assert_eq!(examined(&bench, round(2)), Ok(20));
    assert_eq!(*bench.town.0.recovered.borrow(), vec![LOST]);
}

#[test]
fn a_wrong_size_estimate_fails_a_quiet_database_unless_a_twin_made_it() {
    let mistaken = |node| Node {
        overestimate: 1,
        ..node
    };
    let [first, second] = [Node::new(1, &CONTENTS), Node::new(2, &CONTENTS)];
    let storing = bench(vec![first.clone(), mistaken(second.clone())]);
    assert_eq!(examined(&storing, round(2)), Ok(20));
    assert_eq!(storing.flaws.get(), 2);
    let twin = mistaken(Node::new(3, &CONTENTS).testing());
    let testing = bench(vec![first, second, twin]);
    testing.town.0.twins.borrow_mut().insert(1, 3);
    assert_eq!(examined(&testing, round(2)), Ok(30));
    assert_eq!(testing.flaws.get(), 0);
    let differing = "ConsistencyCheck_InconsistentStorageMetrics";
    assert_eq!(testing.clock.count(differing), 2);
    let kind = "ConsistencyCheck_IncorrectEstimate";
    assert_eq!(testing.clock.count(kind), 2);
}

#[test]
fn reads_are_paced_by_the_quota() {
    let bench = Rc::new(bench(pair()));
    let result = Rc::new(Cell::new(None));
    let (shared, settled) = (bench.clone(), result.clone());
    let paced = Round {
        quota: Quota {
            ceiling: 2,
            target_interval: 60,
            previous_bytes: 0,
        },
        ..round(2)
    };
    TaskId::detach(Box::pin(async move {
        settled.set(Some(examine(&shared.inspection, paced).await));
    }));
    bench.clock.advance(9.9);
    assert_eq!(result.get(), None);
    bench.clock.advance(0.2);
    assert_eq!(result.get(), Some(Ok(20)));
}

#[test]
fn surveyed_holdings_lead_to_the_shard_locations() {
    let bench = bench(pair());
    let range = KeyRange::starting_with(bench::prefixed(b""));
    let holdings = survey(&bench.inspection, &range).now_or_never().unwrap();
    let holdings = holdings.unwrap();
    let located = locate(&bench.inspection, &holdings).now_or_never().unwrap();
    let located = located.unwrap();
    assert_eq!(&located[..3], shards().as_slice());
    assert_eq!(located[3].key.as_ref(), b"\xff\xff");
}

#[test]
fn a_silent_proxy_fails_only_a_quiet_database() {
    let range = KeyRange::starting_with(bench::prefixed(b""));
    let surveyed = |activity| {
        let bench = Bench::new(activity, pair(), shards());
        let holding = Holding {
            range: range.clone(),
            servers: pair(),
        };
        let replies = vec![Err(LOST), Ok(vec![holding])];
        bench.town.0.holdings.replace(replies);
        let survey = survey(&bench.inspection, &range).now_or_never().unwrap();
        (survey.map(|holdings| holdings.len()), bench.flaws.get())
    };
    assert_eq!(surveyed(Activity::Quiet), (Err(Halt::Abandoned), 1));
    assert_eq!(surveyed(Activity::Busy), (Ok(1), 0));
}

#[test]
fn locations_are_requested_again_until_a_server_answers() {
    let bench = bench(pair());
    let holdings = [Holding {
        range: KeyRange::starting_with(bench::prefixed(b"")),
        servers: pair(),
    }];
    bench.town.0.outages.replace(vec![LOST]);
    let located = locate(&bench.inspection, &holdings).now_or_never().unwrap();
    assert_eq!(located.unwrap().len(), 4);
    let retries = bench.clock.count("ConsistencyCheck_RetryGetKeyLocations");
    assert_eq!(retries, 1);
}
