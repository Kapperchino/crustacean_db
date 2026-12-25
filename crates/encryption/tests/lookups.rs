use crustacean_core::chained::ChainedSet;
use crustacean_encryption::{
    cache::KeyCache,
    key::{CheckValue, CipherKey, DatedKey, DomainId, Interval, KeyAddress, KeyId, Validity},
};

const NOW: i64 = 1000;

fn dated(number: i64, refresh_at: i64, expire_at: i64) -> DatedKey {
    DatedKey {
        key: CipherKey {
            address: address(number),
            secret: format!("dom{number}").into(),
            check: CheckValue(0),
        },
        validity: Validity {
            refresh_at,
            expire_at,
        },
    }
}

fn address(number: i64) -> KeyAddress {
    KeyAddress {
        domain: DomainId(number),
        key: KeyId(number as u64),
    }
}

fn fresh() -> DatedKey {
    dated(1, NOW + 300, NOW + 300)
}

fn needs_refresh() -> DatedKey {
    dated(2, NOW - 10, NOW + 300)
}

fn expired() -> DatedKey {
    dated(3, NOW + 300, NOW - 10)
}

#[test]
fn only_a_fresh_latest_key_is_served_for_encryption() {
    let mut cache = KeyCache::default();
    [fresh(), needs_refresh(), expired()]
        .into_iter()
        .for_each(|key| cache.remember_latest(key));
    let wanted: ChainedSet<DomainId> = (1..=4).map(DomainId).collect();
    let sorted = cache.sort_latest(&wanted, NOW as f64);
    assert_eq!(sorted.hits, [fresh()]);
    let mut missing: Vec<i64> = sorted.missing.keys().map(|domain| domain.0).collect();
    missing.sort();
    assert_eq!(missing, [2, 3, 4]);
}

#[test]
fn a_known_key_that_needs_a_refresh_still_decrypts() {
    let mut cache = KeyCache::default();
    [fresh(), needs_refresh(), expired()]
        .into_iter()
        .for_each(|key| cache.remember_known(key));
    let wanted: ChainedSet<KeyAddress> = (1..=4).map(address).collect();
    let sorted = cache.sort_known(&wanted, NOW as f64);
    let mut hits: Vec<i64> = sorted
        .hits
        .iter()
        .map(|dated| dated.key.address.domain.0)
        .collect();
    hits.sort();
    assert_eq!(hits, [1, 2]);
    assert_eq!(sorted.missing.len(), 2);
    assert!(
        [3, 4]
            .map(address)
            .iter()
            .all(|key| sorted.missing.contains(key))
    );
}

#[test]
fn an_expired_latest_key_is_forgotten_but_stays_known() {
    let mut cache = KeyCache::default();
    [fresh(), expired()]
        .into_iter()
        .for_each(|key| cache.remember_latest(key));
    cache.discard_expired_latest(NOW as f64);
    assert!(cache.has_latest(&DomainId(1)));
    assert!(!cache.has_latest(&DomainId(3)));
    let wanted: ChainedSet<KeyAddress> = [address(3)].into_iter().collect();
    assert_eq!(cache.sort_known(&wanted, 0.0).hits.len(), 1);
}

#[test]
fn intervals_follow_the_kms_conventions() {
    let validity = |refresh: Option<i64>, expiry: Option<i64>| {
        let validity = Validity::starting(NOW, 600, refresh.into(), expiry.into());
        [validity.refresh_at, validity.expire_at]
    };
    assert_eq!(validity(None, None), [1600, 1600]);
    assert_eq!(validity(Some(0), Some(0)), [1600, 1600]);
    assert_eq!(validity(Some(20), None), [1020, 1020]);
    assert_eq!(validity(Some(20), Some(50)), [1020, 1050]);
    assert_eq!(validity(Some(-1), Some(50)), [i64::MAX, 1050]);
    assert_eq!(validity(Some(20), Some(-1)), [1020, i64::MAX]);
    assert_eq!(validity(None, Some(5)), [1600, 1005]);
    assert_eq!(Interval::from(Some(i64::MIN)), Interval::Endless);
}

#[test]
fn addresses_scatter_like_the_original_hash() {
    use crustacean_core::chained::Scatter;
    let scatter = |domain, key| {
        KeyAddress {
            domain: DomainId(domain),
            key: KeyId(key),
        }
        .scatter()
    };
    assert_eq!(scatter(0, 0), 14642545639667855512);
    assert_eq!(scatter(1, 1), 18297303017781972032);
    assert_eq!(scatter(-2, 7), 17320703038123849893);
    assert_eq!(scatter(-3, u64::MAX), 6588800854830010660);
    assert_eq!(scatter(i64::MAX, 4096), 15060630859814410467);
}
