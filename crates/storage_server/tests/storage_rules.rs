use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::fault::Fault;
use crustacean_storage_server::{
    feed::Audience,
    moving_ranges::{Admission, Touch, admit, affected},
    pace::{LagLimits, QueueLimits},
    replies,
    tag_pops::{Pop, Popped, Reach, Tenure},
};

fn tag(id: u16) -> Tag {
    Tag {
        locality: Locality(0),
        id,
    }
}

fn tenure(until: i64, id: u16) -> Tenure {
    Tenure {
        until: Version(until),
        tag: tag(id),
    }
}

fn pop(version: i64, reach: Reach) -> Pop {
    Pop {
        version: Version(version),
        reach,
        every_tag_after: Version(50),
    }
}

#[test]
fn the_rate_falls_between_the_soft_and_the_hard_lag() {
    let limits = LagLimits {
        soft: 100,
        hard: 300,
    };
    assert_eq!(limits.rate(0), 1.0);
    assert_eq!(limits.rate(100), 1.0);
    assert_eq!(limits.rate(150), 0.75);
    assert_eq!(limits.rate(300), 0.0);
    assert_eq!(limits.rate(900), 0.0);
}

#[test]
fn a_long_queue_or_a_low_rate_costs_the_server_requests() {
    let limits = QueueLimits {
        target: 1000,
        spring: 100,
    };
    assert_eq!(limits.penalty(0, 1.0), 1.0);
    assert_eq!(limits.penalty(1100, 1.0), 3.0);
    assert_eq!(limits.penalty(1100, 0.25), 4.0);
    assert_eq!(limits.penalty(0, 0.0), 1e6);
}

#[test]
fn tags_whose_time_has_passed_are_popped_once() {
    let held = [tenure(40, 3), tenure(30, 2), tenure(20, 1)];
    let popped = pop(35, Reach::HeldTags).over(&held, &held, tag(4));
    let expected = Popped {
        tags: vec![tag(1), tag(2), tag(3)],
        held: 1,
        every_tag_after: Version(50),
    };
    assert_eq!(popped, expected);
    let popped = pop(20, Reach::HeldTags).over(&held, &held, tag(4));
    assert_eq!((popped.tags, popped.held), (vec![tag(1)], 3));
    let popped = pop(45, Reach::HeldTags).over(&[], &held, tag(4));
    assert_eq!((popped.tags, popped.held), (vec![tag(4)], 0));
}

#[test]
fn every_tag_is_popped_on_request_and_once_after_a_recovery() {
    let every = [tenure(40, 3), tenure(30, 2)];
    let popped = pop(45, Reach::EveryTag).over(&[], &every, tag(4));
    let expected = Popped {
        tags: vec![tag(2), tag(3), tag(4)],
        held: 0,
        every_tag_after: Version(50),
    };
    assert_eq!(popped, expected);
    let popped = pop(51, Reach::HeldTags).over(&every[..1], &every, tag(4));
    let expected = Popped {
        tags: vec![tag(2), tag(3), tag(4)],
        held: 1,
        every_tag_after: Version::LAST,
    };
    assert_eq!(popped, expected);
}

fn range(begin: &'static str, end: &'static str) -> KeyRange {
    KeyRange::new(Bytes::from(begin), Bytes::from(end)).unwrap()
}

#[test]
fn moving_ranges_stay_sorted_and_apart() {
    let ranges = [range("b", "c"), range("f", "h")];
    let admitted = |begin, end| admit(&ranges, &range(begin, end));
    assert_eq!(admitted("a", "b"), Ok(Admission::Added(0)));
    assert_eq!(admitted("c", "f"), Ok(Admission::Added(1)));
    assert_eq!(admitted("h", "k"), Ok(Admission::Added(2)));
    assert_eq!(admitted("f", "h"), Ok(Admission::Known));
    assert_eq!(admitted("f", "g"), Err(Fault::INTERNAL));
}

#[test]
fn a_mutation_touches_the_moving_range_that_holds_it() {
    let touched = |touch| {
        affected(
            [Audience::new(b"b", b"d"), Audience::new(b"f", b"h")],
            touch,
        )
    };
    let clear = |begin, end| Touch::Clear { begin, end };
    assert_eq!(touched(Touch::Key(b"g")), Ok(Some(1)));
    assert_eq!(touched(Touch::Key(b"d")), Ok(None));
    assert_eq!(touched(clear(b"b", b"c")), Ok(Some(0)));
    assert_eq!(touched(clear(b"d", b"f")), Ok(None));
    assert_eq!(touched(clear(b"c", b"e")), Err(Fault::INTERNAL));
}

#[test]
fn clients_hear_of_their_own_mistakes_only() {
    let audience = |code| replies::Audience::from(code);
    assert_eq!(
        audience(ErrorCode::FUTURE_VERSION),
        replies::Audience::Client
    );
    assert_eq!(audience(ErrorCode(2038)), replies::Audience::Client);
    assert_eq!(
        audience(ErrorCode::BLOB_GRANULE_NO_RYW),
        replies::Audience::Server
    );
    assert_eq!(audience(ErrorCode::IO_ERROR), replies::Audience::Server);
}
