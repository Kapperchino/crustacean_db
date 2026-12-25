use std::collections::HashMap;

use crustacean_commit_proxy::expiry::{Expiry, IdempotencyKey, Notice, Verdict};
use crustacean_core::version::Version;
use crustacean_runtime::fault::Fault;
use fastrand::Rng;

fn key(version: i64) -> IdempotencyKey {
    IdempotencyKey {
        version: Version(version),
        batch: 0,
    }
}

#[test]
fn ids_are_cleared_once_all_of_them_expired() {
    for seed in 0..300 {
        let mut rng = Rng::with_seed(seed);
        let counts: HashMap<i64, u32> = (0..20).map(|id| (id, rng.u32(1..5))).collect();
        let mut notices: Vec<_> = counts
            .iter()
            .flat_map(|(id, count)| {
                let expired = std::iter::repeat_n(Notice::Expired, *count as usize);
                expired
                    .chain([Notice::Expected(*count)])
                    .map(|notice| (*id, notice))
            })
            .collect();
        rng.shuffle(&mut notices);
        let mut expiry = Expiry::default();
        let mut left = counts.clone();
        for (id, notice) in notices {
            let verdict = expiry.receive(key(id), notice, 0.0);
            if verdict == Ok(Verdict::Clear) {
                left.remove(&id);
            }
        }
        assert!(left.is_empty());
        assert!(expiry.is_empty());
    }
}

#[test]
fn old_ids_are_purged_by_the_time_they_were_first_seen() {
    let mut expiry = Expiry::default();
    let mut expire = |id, now| expiry.receive(key(id), Notice::Expired, now);
    let expired = [expire(1, 10.9), expire(2, 12.1), expire(1, 20.0)];
    assert_eq!(expired, [Ok(Verdict::Keep); 3]);
    expiry.purge(10);
    assert_eq!(expiry.len(), 2);
    expiry.purge(11);
    assert_eq!(expiry.len(), 1);
    assert_eq!(
        expiry.receive(key(2), Notice::Expected(1), 21.0),
        Ok(Verdict::Clear)
    );
}

#[test]
fn an_id_that_expires_too_often_is_an_error() {
    let mut expiry = Expiry::default();
    let mut receive = |id, notice| expiry.receive(key(id), notice, 0.0);
    let miscounted = Err(Fault::INTERNAL);
    for _ in 0..3 {
        assert_eq!(receive(1, Notice::Expired), Ok(Verdict::Keep));
    }
    assert_eq!(receive(1, Notice::Expected(2)), Ok(Verdict::Keep));
    assert_eq!(receive(1, Notice::Expired), miscounted);
    assert_eq!(receive(2, Notice::Expected(2)), Ok(Verdict::Keep));
    assert_eq!(receive(2, Notice::Expected(2)), miscounted);
    assert_eq!(receive(2, Notice::Expired), Ok(Verdict::Keep));
    assert_eq!(receive(2, Notice::Expired), Ok(Verdict::Clear));
}
