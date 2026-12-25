use crustacean_commit_proxy::batcher::{Batcher, Fullness, Limits, Position, Step, Urgency};
use fastrand::Rng;

const LIMITS: Limits = Limits {
    transactions: 4,
    desired_bytes: 100,
    longest_transaction: 120,
    interval_from_idle: 0.0005,
    trigger_delay: 0.01,
};

#[test]
fn an_idle_proxy_sends_sooner_than_a_busy_one() {
    let mut batcher = Batcher::new(LIMITS);
    let step = batcher.receive(10.0, 0.5, 1, Position::Anywhere);
    assert_eq!(step, Step::Open { wait: 0.0005 });
    batcher.send(10.0);
    let step = batcher.receive(10.25, 0.5, 1, Position::Anywhere);
    assert_eq!(step, Step::Open { wait: 0.25 });
}

#[test]
fn a_transaction_that_must_lead_starts_a_new_batch() {
    let mut batcher = Batcher::new(LIMITS);
    batcher.receive(1.0, 0.5, 1, Position::First);
    assert_eq!(batcher.receive(1.0, 0.5, 1, Position::Anywhere), Step::Join);
    let step = batcher.receive(1.0, 0.5, 1, Position::First);
    assert_eq!(step, Step::Replace { wait: 0.5 });
}

#[test]
fn a_trigger_respects_the_delay_since_the_last_batch() {
    let mut batcher = Batcher::new(LIMITS);
    batcher.send(1.0);
    assert_eq!(batcher.trigger(2.0), Urgency::Now);
    let Urgency::Within(wait) = batcher.trigger(1.0) else {
        panic!("the last batch was just sent");
    };
    assert!((wait - 0.01).abs() < 1e-9);
}

#[test]
fn batches_keep_order_and_stay_within_their_limits() {
    for seed in 0..500 {
        let mut rng = Rng::with_seed(seed);
        let mut batcher = Batcher::new(LIMITS);
        let mut sent: Vec<Vec<i64>> = Vec::new();
        let mut batch: Vec<i64> = Vec::new();
        let sizes: Vec<i64> = (0..100).map(|_| rng.i64(1..=120)).collect();
        for (index, size) in sizes.iter().enumerate() {
            let position = match rng.usize(..10) {
                0 => Position::First,
                _ => Position::Anywhere,
            };
            match batcher.receive(index as f64, 0.5, *size, position) {
                Step::Open { .. } => assert!(batch.is_empty()),
                Step::Join => assert_eq!(position, Position::Anywhere),
                Step::Replace { .. } => sent.push(std::mem::take(&mut batch)),
            }
            batch.push(*size);
            if batcher.fullness() == Fullness::Full {
                batcher.send(index as f64);
                sent.push(std::mem::take(&mut batch));
            }
        }
        sent.push(batch);
        assert_eq!(sent.concat(), sizes);
        for batch in &sent {
            assert!(batch.len() <= LIMITS.transactions);
            assert!(batch.iter().sum::<i64>() <= LIMITS.longest_transaction);
        }
    }
}
