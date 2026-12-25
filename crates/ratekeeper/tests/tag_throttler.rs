mod bench;

use bench::{Bench, tag};
use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_ratekeeper::{
    cluster::{Cluster, Imposition, Row, Section, Transaction},
    ledger::{Cause, CauseCode, ThrottleValue},
    tag::Tag,
    tag_throttler::{TagKnobs, TagThrottler},
    throttles::{AutoKnobs, Automation},
};
use crustacean_runtime::{fault::Fault, host::Operation, promise::Promised};
use futures::FutureExt;

const KNOBS: TagKnobs = TagKnobs {
    automatic: AutoKnobs {
        smoothing_window: 2.0,
        most_tags: 10,
        aggregation_time: 5.0,
        update_interval: 10.0,
        duration: 240.0,
        ramp_up_time: 120.0,
        target_busyness: 0.1,
    },
    default_automation: Automation::Enabled,
    most_manual_tags: 40,
    cleanup_interval: 30.0,
    least_cost: 200.0,
    longest_queue: 1000,
    longest_lag: 1000,
};
const NOW: f64 = 100.0;
const LIVE: f64 = 160.0;
const EXPIRED: f64 = 90.0;
const REFUSAL: Fault = Fault::genuine(ErrorCode::USED_DURING_COMMIT);

#[derive(Clone, Copy)]
enum Writes {
    Accepted,
    Refused,
}

#[derive(Clone)]
struct Stored {
    row: Row,
    writes: Writes,
}

impl Transaction for Stored {
    fn restart(&self) {}

    fn prepare(&self) {}

    fn get(&self, _key: &[u8]) -> Operation<Option<Bytes>> {
        Promised::settled(Ok(None)).boxed_local()
    }

    fn scan(&self, _section: Section) -> Operation<Vec<Row>> {
        Promised::settled(Ok(vec![self.row.clone()])).boxed_local()
    }

    fn set(&self, _key: &[u8], _value: &[u8]) -> Result<(), Fault> {
        match self.writes {
            Writes::Accepted => Ok(()),
            Writes::Refused => Err(REFUSAL),
        }
    }

    fn watch(&self, _key: &[u8]) -> Operation<()> {
        Promised::never().boxed_local()
    }

    fn commit(&self) -> Operation<()> {
        Promised::settled(Ok(())).boxed_local()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        Promised::settled(Err(fault)).boxed_local()
    }
}

impl Cluster for Stored {
    type Transaction = Self;

    fn transaction(&self) -> Self {
        self.clone()
    }

    fn tag(&self, text: Bytes) -> Tag {
        tag(text)
    }

    fn impose(&self, _imposition: Imposition<'_>) -> Result<Operation<()>, Fault> {
        self.set(&[], &[])
            .map(|()| Promised::settled(Ok(())).boxed_local())
    }

    fn expire_throttles(&self) {}
}

fn stored(key: &[u8], expiration: f64, cause: CauseCode) -> (TagThrottler<Bench, Stored>, Bench) {
    let bench = Bench::default();
    bench.move_to(NOW);
    let value = ThrottleValue {
        rate: 10.0,
        expiration,
        duration: 60.0,
        cause,
    };
    let stored = Stored {
        row: Row {
            key: [b"\xff\x02/throttledTags/tag/".as_slice(), key]
                .concat()
                .into(),
            value: value.encoded().into(),
        },
        writes: Writes::Accepted,
    };
    (TagThrottler::new(bench.clone(), stored, KNOBS), bench)
}

fn read(key: &[u8], expiration: f64, cause: CauseCode) -> (TagThrottler<Bench, Stored>, Bench) {
    let (throttler, bench) = stored(key, expiration, cause);
    assert!(throttler.monitor().now_or_never().is_none());
    (throttler, bench)
}

fn refuse(key: &[u8], cause: CauseCode) {
    let (throttler, bench) = stored(key, LIVE, cause);
    let outcome = throttler.monitor().now_or_never();
    assert_eq!(outcome, Some(Err(Fault::INTERNAL)));
    let reported = |kind| bench.reported(kind);
    assert_eq!(reported(c"RatekeeperMonitorThrottlingChangesError"), 1);
}

#[test]
fn an_automatic_throttle_ignores_its_priority() {
    let (throttler, bench) = read(b"\x01\x07\x03foo", LIVE, Cause::BusyRead.into());
    assert_eq!(throttler.automatic_count(), 1);
    assert_eq!(bench.reported(c"UnsetTagThrottledReason"), 0);
    let (throttler, bench) = read(b"\x01\x01\x03foo", LIVE, Cause::Unset.into());
    assert_eq!(throttler.automatic_count(), 1);
    assert_eq!(bench.reported(c"UnsetTagThrottledReason"), 1);
}

#[test]
fn an_automatic_throttle_is_not_caused_manually() {
    refuse(b"\x01\x01\x03foo", Cause::Manual.into());
}

#[test]
fn an_automatic_throttle_has_a_known_cause() {
    refuse(b"\x01\x01\x03foo", CauseCode(9));
}

#[test]
fn a_throttle_names_one_tag() {
    refuse(b"\x00\x01\x03foo\x03bar", Cause::Manual.into());
    refuse(b"\x00\x01\x04foo", Cause::Manual.into());
}

#[test]
fn a_manual_throttle_ignores_its_cause() {
    let (throttler, _) = read(b"\x00\x01\x03foo", LIVE, CauseCode(9));
    assert_eq!(throttler.manual_count(), 1);
}

#[test]
fn a_manual_throttle_has_a_known_priority() {
    refuse(b"\x00\x07\x03foo", Cause::Manual.into());
}

#[test]
fn an_expired_throttle_may_have_an_unknown_priority_and_cause() {
    let (throttler, _) = read(b"\x00\x07\x03foo", EXPIRED, Cause::Manual.into());
    assert_eq!(throttler.manual_count(), 0);
    let (throttler, _) = read(b"\x01\x07\x03foo", EXPIRED, Cause::Manual.into());
    assert_eq!(throttler.automatic_count(), 0);
}

#[test]
fn a_refused_write_is_reported_and_recovered() {
    let bench = Bench::default();
    let stored = Stored {
        row: Row {
            key: Bytes::new(),
            value: Bytes::new(),
        },
        writes: Writes::Refused,
    };
    let throttler = TagThrottler::new(bench.clone(), stored, KNOBS);
    assert_eq!(throttler.monitor().now_or_never(), Some(Err(REFUSAL)));
    let events = bench.events();
    let reported: Vec<_> = events
        .iter()
        .map(|event| (event.kind, event.fault))
        .collect();
    assert_eq!(
        reported,
        [(c"RatekeeperMonitorThrottlingChangesError", Some(REFUSAL))]
    );
}
