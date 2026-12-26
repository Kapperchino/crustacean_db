mod bench;

use bench::{Behaviour, Bench, Call, LONGEST_EVENT, REFUSAL, address};
use crustacean_encryption::{
    fault::CONNECTION_FAILED,
    inquiry::{Halt, Inquiry, KeyRing, ProxyRequest, Reach, UniqueId},
    key::{DomainId, KeyAddress, Validity},
    proxy::{Duty, Tally},
};
use crustacean_runtime::{event::Length, fault::Fault, promise::Promised};

fn latest(bench: &Bench, domains: &[i64]) -> Promised<KeyRing> {
    let wanted = domains.iter().copied().map(DomainId).collect();
    bench.inquire(ProxyRequest::LatestKeys, wanted)
}

fn known(bench: &Bench, wanted: &[KeyAddress]) -> Promised<KeyRing> {
    bench.inquire(ProxyRequest::KnownKeys, wanted.to_vec())
}

fn addresses(ring: Promised<KeyRing>) -> Vec<KeyAddress> {
    ring.outcome()
        .expect("answered")
        .expect("found")
        .keys
        .iter()
        .map(|dated| dated.key.address)
        .collect()
}

fn health(bench: &Bench) -> [Reach; 2] {
    let health = bench.ask(ProxyRequest::Health);
    let health = health.outcome().expect("answered").expect("known");
    [health.kms, health.proxy]
}

#[test]
fn keys_are_fetched_once_and_then_cached() {
    let bench = Bench::new(Duty::KeysAndMetadata);
    assert_eq!(addresses(latest(&bench, &[7, 7])), [address(7, 1)]);
    assert_eq!(bench.kms.take_calls(), [Call::Latest(vec![DomainId(7)])]);
    assert_eq!(addresses(latest(&bench, &[7])), [address(7, 1)]);
    let ring = known(&bench, &[address(7, 1)]).outcome();
    let ring = ring.expect("answered").expect("found");
    assert_eq!((ring.hits, ring.keys[0].validity), (1, Validity::ENDLESS));
    assert_eq!(bench.kms.take_calls(), []);
    let tallies = [
        Tally::LatestKeyMisses,
        Tally::LatestKeyHits,
        Tally::KnownKeyHits,
    ];
    assert_eq!(tallies.map(|tally| bench.kms.total(tally)), [1, 1, 1]);
}

#[test]
fn a_key_past_its_refresh_only_decrypts() {
    let bench = Bench::new(Duty::KeysAndMetadata);
    bench.kms.grant_for(Some(20), Some(50));
    latest(&bench, &[7]);
    bench.kms.behave(Behaviour::Failing(REFUSAL));
    bench.clock.advance(21.0);
    assert_eq!(latest(&bench, &[7]).outcome(), Some(Err(REFUSAL)));
    assert_eq!(addresses(known(&bench, &[address(7, 1)])), [address(7, 1)]);
    bench.clock.advance(30.0);
    let refused = known(&bench, &[address(7, 1)]);
    assert_eq!(refused.outcome(), Some(Err(REFUSAL)));
    assert_eq!(bench.kms.total(Tally::ErrorsReplied), 2);
    assert_eq!(bench.serving.outcome(), None);
}

#[test]
fn the_refresh_cycle_renews_keys_before_they_go_stale() {
    let bench = Bench::new(Duty::KeysAndMetadata);
    bench.kms.grant_for(Some(100), Some(100));
    latest(&bench, &[7]);
    bench.kms.rotate();
    bench.clock.advance(61.0);
    assert_eq!(bench.kms.total(Tally::KeysRefreshed), 1);
    assert_eq!(addresses(latest(&bench, &[7])), [address(7, 2)]);
    assert_eq!(addresses(known(&bench, &[address(7, 1)])), [address(7, 1)]);
}

#[test]
fn an_unreachable_kms_degrades_but_does_not_stop_the_proxy() {
    let bench = Bench::new(Duty::KeysAndMetadata);
    assert_eq!(health(&bench), [Reach::Unreachable; 2]);
    bench.kms.grant_for(Some(1000), Some(1000));
    latest(&bench, &[7]);
    assert_eq!(health(&bench), [Reach::Connected; 2]);
    bench.kms.behave(Behaviour::Failing(CONNECTION_FAILED));
    let refused = latest(&bench, &[8]);
    assert_eq!(refused.outcome(), Some(Err(CONNECTION_FAILED)));
    assert_eq!(health(&bench), [Reach::Unreachable, Reach::Connected]);
    assert_eq!(addresses(latest(&bench, &[7])), [address(7, 1)]);
    bench.kms.behave(Behaviour::Serving);
    bench.clock.advance(20.0);
    assert_eq!(health(&bench), [Reach::Connected; 2]);
    assert_eq!(bench.serving.outcome(), None);
}

#[test]
fn a_silent_kms_fails_the_health_check_after_a_timeout() {
    let bench = Bench::new(Duty::KeysAndMetadata);
    bench.kms.behave(Behaviour::Silent);
    bench.clock.advance(11.0);
    assert_eq!(bench.kms.total(Tally::HealthCheckErrors), 0);
    bench.clock.advance(1.0);
    assert_eq!(bench.kms.total(Tally::HealthCheckErrors), 1);
    assert_eq!(health(&bench), [Reach::Unreachable, Reach::Connected]);
}

#[test]
fn a_refresh_may_describe_many_keys() {
    let bench = Bench::new(Duty::KeysAndMetadata);
    bench.clock.advance(61.0);
    let length = bench.clock.length_of("RefreshEKsStart");
    assert_eq!(length, Some(Length::UpTo(LONGEST_EVENT)));
}

#[test]
fn a_key_with_a_wrong_check_value_stops_the_proxy() {
    let bench = Bench::new(Duty::KeysAndMetadata);
    bench.kms.behave(Behaviour::Corrupting);
    assert_eq!(latest(&bench, &[7]).outcome(), None);
    assert_eq!(bench.serving.outcome(), Some(Ok(())));
    let kinds = bench.clock.kinds();
    assert!(kinds.contains(&"BlobCipherKeyInitBaseCipherKCVMismatch".to_owned()));
    assert_eq!(kinds.last().map(String::as_str), Some("EKPTerminated"));
    assert!(!kinds.contains(&"InsertIntoBaseCipherIdCache".to_owned()));
}

#[test]
fn a_failed_key_check_is_treated_like_a_failed_fetch() {
    let bench = Bench::new(Duty::KeysAndMetadata);
    bench.kms.behave(Behaviour::Uncheckable(REFUSAL));
    assert_eq!(latest(&bench, &[7]).outcome(), Some(Err(REFUSAL)));
    assert_eq!(bench.kms.total(Tally::ErrorsReplied), 1);
    assert_eq!(bench.serving.outcome(), None);
    bench.kms.behave(Behaviour::Uncheckable(Fault::INTERNAL));
    assert_eq!(latest(&bench, &[7]).outcome(), None);
    assert_eq!(bench.serving.outcome(), Some(Ok(())));
    let kinds = bench.clock.kinds();
    assert!(kinds.ends_with(&["GetLatestCipherKeys".to_owned(), "EKPTerminated".to_owned()]));
}

#[test]
fn a_failed_assertion_in_a_lookup_ends_the_proxy() {
    let bench = Bench::new(Duty::KeysAndMetadata);
    bench.kms.behave(Behaviour::Broken);
    assert_eq!(latest(&bench, &[7]).outcome(), None);
    assert_eq!(bench.serving.outcome(), Some(Ok(())));
    assert_eq!(
        bench.clock.kinds().last().map(String::as_str),
        Some("EKPTerminated")
    );
}

#[test]
fn metadata_is_cached_for_its_lifetime() {
    let bench = Bench::new(Duty::MetadataOnly);
    let ask = || {
        let wanted = vec![DomainId(3)];
        let found = bench.inquire(ProxyRequest::Metadata, wanted).outcome();
        found.expect("answered").expect("found").len()
    };
    assert_eq!([ask(), ask()], [1, 1]);
    bench.clock.advance(61.0);
    assert_eq!(ask(), 1);
    let calls = bench.kms.take_calls();
    let fetched = |call: &&Call| matches!(call, Call::Metadata(_));
    assert_eq!(calls.iter().filter(fetched).count(), 2);
}

#[test]
fn a_dropped_proxy_still_tells_which_keys_it_was_asked_for() {
    let bench = Bench::new(Duty::KeysAndMetadata);
    bench.kms.behave(Behaviour::Silent);
    let trace = Some(UniqueId([5, 6]));
    let asked = bench.ask(|reply| {
        ProxyRequest::LatestKeys(Inquiry {
            wanted: vec![DomainId(7)],
            trace,
            reply,
        })
    });
    assert_eq!(asked.outcome(), None);
    let requester = UniqueId([8, 9]);
    bench.ask(|reply| ProxyRequest::Halt(Halt { requester, reply }));
    let kinds = bench.clock.kinds();
    assert_eq!(kinds[kinds.len() - 2..], ["EKPHalted", "GetByDomIds"]);
}

#[test]
fn halting_ends_quietly() {
    let bench = Bench::new(Duty::KeysAndMetadata);
    let requester = UniqueId([8, 9]);
    let halted = bench.ask(|reply| ProxyRequest::Halt(Halt { requester, reply }));
    assert_eq!(halted.outcome(), Some(Ok(())));
    assert_eq!(bench.serving.outcome(), Some(Ok(())));
    assert_eq!(
        bench.clock.kinds().last().map(String::as_str),
        Some("EKPHalted")
    );
}

#[test]
fn an_unencrypted_cluster_refuses_key_requests() {
    let bench = Bench::new(Duty::MetadataOnly);
    assert_eq!(latest(&bench, &[1]).outcome(), None);
    assert_eq!(bench.serving.outcome(), Some(Ok(())));
    assert_eq!(
        bench.clock.kinds().last().map(String::as_str),
        Some("EKPTerminated")
    );
}

#[test]
fn every_open_lookup_complains_when_the_proxy_leaves() {
    let bench = Bench::new(Duty::KeysAndMetadata);
    bench.kms.behave(Behaviour::Owing);
    let _asked = [1, 2, 3].map(|key| known(&bench, &[address(7, key)]));
    let requester = UniqueId([8, 9]);
    bench.ask(|reply| ProxyRequest::Halt(Halt { requester, reply }));
    let kinds = bench.clock.kinds();
    let complaint = "GetCipherKeysByKeyIds";
    assert_eq!(
        kinds[kinds.len() - 4..],
        ["EKPHalted", complaint, complaint, complaint]
    );
}
