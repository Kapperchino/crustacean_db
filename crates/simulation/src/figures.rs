use crustacean_exported::exported;
use crustacean_shard_teams::figures::{Crew, Figures, InFlight, Metrics, SpaceRules};

use crate::{host::FlowHost, memory::Items};

#[repr(C)]
#[derive(Clone, Copy)]
pub struct RawFigures {
    load: i64,
    read_load: i64,
    available: i64,
    capacity: i64,
    queue: i64,
    data_in_flight: i64,
    read_in_flight: i64,
    cpu: f64,
    measured: i32,
    has_cpu: i32,
}

impl From<RawFigures> for Figures {
    fn from(raw: RawFigures) -> Self {
        let metrics = Metrics {
            load: raw.load,
            read_load: raw.read_load,
            available: raw.available,
            capacity: raw.capacity,
            queue: raw.queue,
        };
        Self {
            metrics: (raw.measured != 0).then_some(metrics),
            cpu: (raw.has_cpu != 0).then_some(raw.cpu),
            data_in_flight: raw.data_in_flight,
            read_in_flight: raw.read_in_flight,
        }
    }
}

type RawCrew = Items<RawFigures>;

unsafe fn consult<T>(crew: &RawCrew, question: impl FnOnce(Crew<'_>) -> T) -> T {
    let members = unsafe { crew.as_slice() }.iter().copied();
    let members: Vec<Figures> = members.map(Figures::from).collect();
    question(members.iter().collect())
}

fn in_flight(counted: i32, penalty: f64) -> InFlight {
    match counted {
        0 => InFlight::Ignored,
        _ => InFlight::Counted(penalty),
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_crew_load(
    crew: RawCrew,
    counted: i32,
    penalty: f64,
    rules: SpaceRules,
) -> i64 {
    let host = FlowHost { id: [0, 0] };
    unsafe {
        consult(&crew, |crew| {
            crew.load(in_flight(counted, penalty), &rules, &host)
        })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_crew_read_load(
    crew: RawCrew,
    counted: i32,
    penalty: f64,
) -> f64 {
    unsafe { consult(&crew, |crew| crew.read_load(in_flight(counted, penalty))) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_crew_average_cpu(crew: RawCrew) -> f64 {
    unsafe { consult(&crew, |crew| crew.average_cpu()) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_crew_data_in_flight(crew: RawCrew) -> i64 {
    unsafe { consult(&crew, |crew| crew.data_in_flight()) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_crew_reads_in_flight(crew: RawCrew) -> i64 {
    unsafe { consult(&crew, |crew| crew.read_in_flight()) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_crew_longest_queue(crew: RawCrew) -> i64 {
    unsafe { consult(&crew, |crew| crew.longest_queue()) }.unwrap_or(-1)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_crew_least_space(crew: RawCrew, counted: i32) -> i64 {
    unsafe { consult(&crew, |crew| crew.least_space(in_flight(counted, 1.0))) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_crew_least_ratio(crew: RawCrew, counted: i32) -> f64 {
    unsafe { consult(&crew, |crew| crew.least_ratio(in_flight(counted, 1.0))) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_crew_has_room(
    crew: RawCrew,
    ratio: f64,
    rules: SpaceRules,
) -> i32 {
    i32::from(unsafe { consult(&crew, |crew| crew.has_room(ratio, &rules)) })
}
