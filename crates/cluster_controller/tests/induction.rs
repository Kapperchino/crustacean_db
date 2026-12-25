#[path = "bench/mod.rs"]
mod bench;

use std::cell::RefCell;

use bench::Bench;
use bytes::Bytes;
use crustacean_cluster_controller::induction::{
    Bandwidth, Envoy, Induction, Milestone, Passage, Position,
};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Operation, Setting},
};
use futures::{FutureExt, future::ready};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Deed {
    Sent { sequence: i64, position: Position },
    Marked(Milestone),
    Primed(usize),
}

struct Keys(Vec<u8>);

impl Passage for Keys {
    fn last_key(&self) -> Option<Bytes> {
        self.0.last().map(|last| Bytes::copy_from_slice(&[*last]))
    }

    fn weight(&self) -> i64 {
        self.0.len() as i64
    }
}

struct Courier<'a> {
    bench: Bench,
    version: Version,
    rows: u8,
    received: &'a RefCell<Vec<u8>>,
    deeds: &'a RefCell<Vec<Deed>>,
}

impl Envoy for Courier<'_> {
    type Host = Bench;
    type Passage = Keys;

    fn host(&self) -> &Bench {
        &self.bench
    }

    fn version(&self) -> Version {
        self.version
    }

    fn read(&self, after: Option<Bytes>, rows: usize) -> Result<Keys, Fault> {
        let first = after.map_or(0, |after| after[0] + 1);
        Ok(Keys((first..self.rows).take(rows).collect()))
    }

    fn send(&self, passage: &Keys, sequence: i64, position: Position) -> Operation<()> {
        self.received.borrow_mut().extend(&passage.0);
        self.deeds
            .borrow_mut()
            .push(Deed::Sent { sequence, position });
        ready(Ok(())).boxed_local()
    }

    fn mark(&self, milestone: Milestone) {
        self.deeds.borrow_mut().push(Deed::Marked(milestone));
    }

    fn resolvers(&self) -> usize {
        2
    }

    fn prime(&self, resolver: usize) -> Operation<()> {
        self.deeds.borrow_mut().push(Deed::Primed(resolver));
        ready(Ok(())).boxed_local()
    }
}

struct Delivery {
    outcome: Option<Result<(), Fault>>,
    received: Vec<u8>,
    deeds: Vec<Deed>,
}

fn deliver(seed: u64, version: Version, rows: u8) -> Delivery {
    let (received, deeds) = Default::default();
    let induction = Induction {
        envoy: Courier {
            bench: Bench::seeded(seed, Setting::Simulated),
            version,
            rows,
            received: &received,
            deeds: &deeds,
        },
        bandwidth: Bandwidth {
            rows: 4,
            outstanding: 5,
        },
    };
    let outcome = induction.run().now_or_never();
    Delivery {
        outcome,
        received: received.take(),
        deeds: deeds.take(),
    }
}

#[test]
fn every_row_is_sent_once_and_only_the_last_passage_is_last() {
    (0..200).for_each(|seed| {
        let rows = (seed % 23 + 1) as u8;
        let delivery = deliver(seed, Version(5), rows);
        assert_eq!(delivery.outcome, Some(Ok(())));
        assert_eq!(delivery.received, (0..rows).collect::<Vec<u8>>());
        let sent = delivery.deeds.len() - 4;
        let expected = (0..sent).map(|index| Deed::Sent {
            sequence: index as i64,
            position: match index + 1 == sent {
                true => Position::Last,
                false => Position::Middle,
            },
        });
        let ending = [
            Deed::Marked(Milestone::StateSent),
            Deed::Primed(0),
            Deed::Primed(1),
            Deed::Marked(Milestone::ResolversReady),
        ];
        assert_eq!(delivery.deeds, expected.chain(ending).collect::<Vec<_>>());
    });
}

#[test]
fn a_recovery_transaction_without_a_version_is_refused() {
    let delivery = deliver(1, Version(0), 3);
    let refused = Fault::genuine(ErrorCode::INTERNAL_ERROR);
    assert_eq!(delivery.outcome, Some(Err(refused)));
    assert!(delivery.deeds.is_empty());
}
