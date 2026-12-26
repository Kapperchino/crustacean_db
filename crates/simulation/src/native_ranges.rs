use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_exported::exported;
use crustacean_native_client::{
    chart::{Direction, Side},
    journey::{
        Ask, Course, Delivery, Departure, Journey, Opening, Outcome, Recourse, Reply, Rest, Shard,
        Sought, Stage, Trip,
    },
    limits::{Limits, Quota},
    selector::{Pursuit, Selector},
    survey::{Leg, Repair, Survey},
};
use crustacean_runtime::{codec::Coded, coded};

use crate::{
    memory::{Collector, Items},
    status::asked,
};

type Receiver = Collector<Items<u8>>;

const VIOLATED: i32 = -1;

fn answer(value: &impl Coded, receiver: &Receiver) {
    let mut answer = Vec::new();
    value.write(&mut answer);
    receiver.extend([Items::from(answer.as_slice())]);
}

struct Travel {
    begin: Selector,
    end: Selector,
    limits: Limits,
    reverse: bool,
}

coded!(Travel {
    begin,
    end,
    limits,
    reverse
});

fn direction(reverse: bool) -> Direction {
    match reverse {
        true => Direction::Backward,
        false => Direction::Forward,
    }
}

impl From<Travel> for Trip {
    fn from(travel: Travel) -> Self {
        Self {
            begin: travel.begin,
            end: travel.end,
            limits: travel.limits,
            direction: direction(travel.reverse),
        }
    }
}

struct RawSought {
    key: Bytes,
    before: bool,
}

coded!(RawSought { key, before });

impl From<Sought> for RawSought {
    fn from(sought: Sought) -> Self {
        Self {
            key: sought.key,
            before: sought.side == Side::Before,
        }
    }
}

struct RawAsk {
    begin: Selector,
    end: Selector,
    quota: Quota,
}

coded!(RawAsk { begin, end, quota });

impl From<Ask> for RawAsk {
    fn from(Ask { begin, end, quota }: Ask) -> Self {
        Self { begin, end, quota }
    }
}

struct RawStage {
    kind: i32,
    at_once: bool,
    more: bool,
    through: Option<Bytes>,
}

coded!(RawStage {
    kind,
    at_once,
    more,
    through
});

impl RawStage {
    fn plain(kind: i32) -> Self {
        Self {
            kind,
            at_once: false,
            more: false,
            through: None,
        }
    }
}

impl From<Stage> for RawStage {
    fn from(stage: Stage) -> Self {
        match stage {
            Stage::Continue => Self::plain(0),
            Stage::FallBack => Self::plain(1),
            Stage::Finish(ending) => Self {
                kind: 2,
                at_once: ending.delivery == Delivery::AtOnce,
                more: ending.rest == Rest::More,
                through: ending.through,
            },
        }
    }
}

struct RawRecourse {
    kind: i32,
    sought: RawSought,
}

coded!(RawRecourse { kind, sought });

impl From<Recourse> for RawRecourse {
    fn from(recourse: Recourse) -> Self {
        let nowhere = RawSought {
            key: Bytes::new(),
            before: false,
        };
        let (kind, sought) = match recourse {
            Recourse::Fail => (0, nowhere),
            Recourse::FallBack(sought) => (1, sought.into()),
            Recourse::Retry(sought) => (2, sought.into()),
        };
        Self { kind, sought }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_journey_open(
    question: Items<u8>,
    at_start: &mut i32,
) -> *mut Journey {
    let travel: Travel = unsafe { asked(&question) };
    match Journey::depart(travel.into()) {
        Ok(Departure { journey, opening }) => {
            *at_start = i32::from(opening == Opening::Start);
            Box::into_raw(Box::new(journey))
        }
        Err(_) => std::ptr::null_mut(),
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_journey_close(journey: *mut Journey) {
    drop(unsafe { Box::from_raw(journey) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_journey_course(
    journey: *const Journey,
    receiver: Receiver,
) {
    let sought = match unsafe { &*journey }.course() {
        Course::Arrived => None,
        Course::Locate(sought) => Some(RawSought::from(sought)),
    };
    answer(&sought, &receiver);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_journey_standing(
    journey: *const Journey,
    receiver: Receiver,
) {
    answer(&unsafe { &*journey }.standing(), &receiver);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_journey_ask(
    journey: *mut Journey,
    question: Items<u8>,
    most: i32,
    receiver: Receiver,
) {
    let (journey, shard): (_, Shard) = unsafe { (&mut *journey, asked(&question)) };
    answer(&RawAsk::from(journey.ask(shard, most)), &receiver);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_journey_digest(
    journey: *mut Journey,
    question: Items<u8>,
    receiver: Receiver,
) {
    let (journey, reply): (_, Reply) = unsafe { (&mut *journey, asked(&question)) };
    let stage = journey
        .digest(&reply)
        .map_or_else(|_| RawStage::plain(VIOLATED), RawStage::from);
    answer(&stage, &receiver);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_journey_recourse(
    journey: *const Journey,
    code: i32,
    receiver: Receiver,
) {
    let recourse = unsafe { &*journey }.recourse(ErrorCode(code));
    answer(&RawRecourse::from(recourse), &receiver);
}

struct Account {
    travel: Travel,
    outcome: Outcome,
}

coded!(Account { travel, outcome });

#[exported]
pub unsafe extern "C-unwind" fn crustacean_range_conflict(question: Items<u8>, receiver: Receiver) {
    let Account { travel, outcome } = unsafe { asked(&question) };
    answer(&Trip::from(travel).conflict(&outcome), &receiver);
}

struct Plan {
    keys: Shard,
    limits: Limits,
    reverse: bool,
}

coded!(Plan {
    keys,
    limits,
    reverse
});

#[exported]
pub unsafe extern "C-unwind" fn crustacean_exact_open(question: Items<u8>) -> *mut Survey {
    let Plan {
        keys,
        limits,
        reverse,
    } = unsafe { asked(&question) };
    let survey = Survey::new(keys, limits, direction(reverse));
    Box::into_raw(Box::new(survey))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_exact_close(survey: *mut Survey) {
    drop(unsafe { Box::from_raw(survey) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_exact_keys(survey: *const Survey, receiver: Receiver) {
    answer(unsafe { &*survey }.keys(), &receiver);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_exact_shard(survey: *const Survey, receiver: Receiver) {
    answer(unsafe { &*survey }.shard(), &receiver);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_exact_current(survey: *const Survey) -> i32 {
    unsafe { &*survey }.current() as i32
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_exact_enter(survey: *mut Survey, question: Items<u8>) {
    let (survey, shards) = unsafe { (&mut *survey, asked(&question)) };
    survey.enter(shards);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_exact_ask(
    survey: *const Survey,
    most: i32,
    receiver: Receiver,
) {
    answer(&RawAsk::from(unsafe { &*survey }.ask(most)), &receiver);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_exact_digest(
    survey: *mut Survey,
    question: Items<u8>,
) -> i32 {
    let (survey, reply): (_, Reply) = unsafe { (&mut *survey, asked(&question)) };
    match survey.digest(&reply) {
        Ok(Leg::Ask) => 0,
        Ok(Leg::Locate) => 1,
        Ok(Leg::Finish(Rest::Nothing)) => 2,
        Ok(Leg::Finish(Rest::More)) => 3,
        Err(_) => VIOLATED,
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_exact_repair(survey: *mut Survey, code: i32) -> i32 {
    match unsafe { &mut *survey }.repair(ErrorCode(code)) {
        Repair::Fail => 0,
        Repair::Refresh => 1,
    }
}

struct RawPursuit {
    found: bool,
    selector: Selector,
}

coded!(RawPursuit { found, selector });

impl From<Pursuit> for RawPursuit {
    fn from(pursuit: Pursuit) -> Self {
        match pursuit {
            Pursuit::Found(key) => Self {
                found: true,
                selector: Selector::first_at_or_after(key),
            },
            Pursuit::Ask(selector) => Self {
                found: false,
                selector,
            },
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_selector_pursue(
    question: Items<u8>,
    replied: i32,
    receiver: Receiver,
) {
    let selector: Selector = unsafe { asked(&question) };
    let pursuit = match replied {
        0 => selector.pursuit(),
        _ => selector.pursuit_after_reply(),
    };
    answer(&RawPursuit::from(pursuit), &receiver);
}
