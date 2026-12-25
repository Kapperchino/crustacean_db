use crustacean_core::{error::ErrorCode, tag::Tag, version::Version};
use crustacean_log::{
    identity::LogId,
    peek::Scope,
    sessions::{Effort, Handoff, SessionRules, Sessions, Turn},
};

const RULES: SessionRules = SessionRules {
    window: 2,
    expiry: 10.0,
    logged: 1,
    logging_delay: 5.0,
};
const EFFORT: Effort = Effort {
    queued: 0.0,
    blocked: 0.0,
    worked: 0.0,
    bytes: 100,
};

fn turn(session: u64, number: i32) -> Turn {
    Turn {
        session: LogId([session, 0]),
        number,
    }
}

fn from(begin: i64) -> Handoff {
    Handoff {
        begin: Version(begin),
        scope: Scope::Everything,
    }
}

fn code<T>(result: Result<T, crustacean_runtime::fault::Fault>) -> Option<ErrorCode> {
    result.err().map(|fault| fault.code)
}

#[test]
fn each_turn_starts_where_the_previous_one_ended() {
    let sessions = Sessions::new(RULES);
    let first = sessions.enter(turn(1, 0), Tag::CACHE, from(5), 0.0);
    assert_eq!(first.unwrap().outcome(), Some(Ok(from(5))));
    let second = sessions
        .enter(turn(1, 1), Tag::CACHE, from(0), 0.0)
        .unwrap();
    assert_eq!(second.outcome(), None);
    sessions.conclude(turn(1, 0), from(9), 0.0).unwrap();
    assert_eq!(second.outcome(), Some(Ok(from(9))));
}

#[test]
fn a_repeated_turn_must_end_where_it_did_before() {
    let sessions = Sessions::new(RULES);
    sessions
        .enter(turn(1, 0), Tag::CACHE, from(5), 0.0)
        .unwrap();
    sessions.conclude(turn(1, 0), from(9), 0.0).unwrap();
    assert!(sessions.conclude(turn(1, 0), from(9), 0.0).is_ok());
    let changed = sessions.conclude(turn(1, 0), from(8), 0.0);
    assert_eq!(code(changed), Some(ErrorCode::OPERATION_OBSOLETE));
}

#[test]
fn turns_that_leave_the_window_become_obsolete() {
    let sessions = Sessions::new(RULES);
    let unknown = sessions.enter(turn(1, 2), Tag::CACHE, from(0), 0.0);
    assert_eq!(code(unknown), Some(ErrorCode::OPERATION_OBSOLETE));
    let waiting = sessions
        .enter(turn(1, 1), Tag::CACHE, from(0), 0.0)
        .unwrap();
    sessions
        .enter(turn(1, 2), Tag::CACHE, from(0), 0.0)
        .unwrap();
    assert_eq!(waiting.outcome(), None);
    sessions
        .enter(turn(1, 3), Tag::CACHE, from(0), 0.0)
        .unwrap();
    let ended = waiting.outcome().expect("the turn left the window");
    assert_eq!(code(ended), Some(ErrorCode::OPERATION_OBSOLETE));
    let late = sessions.enter(turn(1, 1), Tag::CACHE, from(0), 0.0);
    assert_eq!(code(late), Some(ErrorCode::OPERATION_OBSOLETE));
}

#[test]
fn idle_sessions_expire_and_fail_their_waiting_turns() {
    let sessions = Sessions::new(RULES);
    assert_eq!(sessions.expire(0.0), 10.0);
    let waiting = sessions
        .enter(turn(1, 1), Tag::CACHE, from(0), 1.0)
        .unwrap();
    sessions
        .enter(turn(2, 0), Tag::CACHE, from(0), 4.0)
        .unwrap();
    assert_eq!(sessions.expire(5.0), 6.0);
    assert_eq!(waiting.outcome(), None);
    assert_eq!(sessions.expire(11.0), 3.0);
    let ended = waiting.outcome().expect("the session expired");
    assert_eq!(code(ended), Some(ErrorCode::TIMED_OUT));
}

#[test]
fn handing_on_a_turn_creates_its_session_again() {
    let sessions = Sessions::new(RULES);
    sessions
        .enter(turn(1, 0), Tag::CACHE, from(5), 0.0)
        .unwrap();
    sessions.expire(10.0);
    let forgotten = sessions.enter(turn(1, 4), Tag::CACHE, from(0), 10.0);
    assert_eq!(code(forgotten), Some(ErrorCode::OPERATION_OBSOLETE));
    sessions.hand_on(turn(1, 3), from(9), 10.0);
    let next = sessions.enter(turn(1, 4), Tag::CACHE, from(0), 10.0);
    assert_eq!(next.unwrap().outcome(), Some(Ok(from(9))));
}

#[test]
fn only_passing_a_turn_on_renews_its_session() {
    let handed = Sessions::new(RULES);
    handed.hand_on(turn(1, 3), from(9), 10.0);
    handed.expire(10.0);
    let next = handed.enter(turn(1, 4), Tag::CACHE, from(0), 10.0);
    assert_eq!(code(next), Some(ErrorCode::OPERATION_OBSOLETE));
    let passed = Sessions::new(RULES);
    passed.pass_on(turn(1, 3), from(9), 10.0);
    passed.expire(10.0);
    let next = passed.enter(turn(1, 4), Tag::CACHE, from(0), 10.0);
    assert_eq!(next.unwrap().outcome(), Some(Ok(from(9))));
}

#[test]
fn handing_on_a_settled_turn_keeps_its_first_result() {
    let sessions = Sessions::new(RULES);
    sessions
        .enter(turn(1, 0), Tag::CACHE, from(5), 0.0)
        .unwrap();
    sessions.conclude(turn(1, 0), from(9), 0.0).unwrap();
    sessions.hand_on(turn(1, 0), from(7), 0.0);
    let next = sessions.enter(turn(1, 1), Tag::CACHE, from(0), 0.0);
    assert_eq!(next.unwrap().outcome(), Some(Ok(from(9))));
}

#[test]
fn only_the_busiest_sessions_are_summarised() {
    let sessions = Sessions::new(RULES);
    [(1, 1), (2, 3), (3, 2)]
        .into_iter()
        .for_each(|(id, peeks)| {
            (0..peeks).for_each(|_| sessions.record(turn(id, 0), &EFFORT, 0.0));
        });
    assert_eq!(sessions.summaries(1.0).len(), 1);
    assert_eq!(sessions.summaries(2.0).len(), 1);
    assert_eq!(sessions.summaries(3.0).len(), 1);
    assert_eq!(sessions.summaries(4.0).len(), 0);
}
