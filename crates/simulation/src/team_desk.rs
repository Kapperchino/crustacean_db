use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_shard_teams::{
    roster::ServerId,
    team_request::{
        Catch, Demands, Outlook, Phase, Replicas, Search, Source, Stock, TeamDesk, find_team,
    },
};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Items, flagged, written},
};

#[repr(C)]
pub struct RawDesk {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawMoment {
    at: f64,
    is_known: i32,
}

#[repr(C)]
struct RawSearch {
    unmeasured: i64,
    overlong: i64,
    has_team: i32,
}

unsafe extern "C-unwind" {
    fn crustacean_team_desk_drop(desk: *mut RawDesk);
    fn crustacean_team_desk_settle(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_team_desk_is_preparing(desk: *mut RawDesk) -> i32;
    fn crustacean_team_desk_answer_unprepared(desk: *mut RawDesk);
    fn crustacean_team_desk_refresh_pivots(desk: *mut RawDesk);
    fn crustacean_team_desk_knows_source(desk: *mut RawDesk) -> i32;
    fn crustacean_team_desk_has_teams(desk: *mut RawDesk) -> i32;
    fn crustacean_team_desk_replicas(desk: *mut RawDesk) -> Replicas;
    fn crustacean_team_desk_gather(desk: *mut RawDesk, replicas: i32) -> i32;
    fn crustacean_team_desk_first_shortage(desk: *mut RawDesk, replicas: i32) -> RawMoment;
    fn crustacean_team_desk_keep_first_shortage(
        desk: *mut RawDesk,
        replicas: i32,
        since: RawMoment,
    );
    fn crustacean_team_desk_patience(desk: *mut RawDesk) -> f64;
    fn crustacean_team_desk_mark_short(desk: *mut RawDesk);
    fn crustacean_team_desk_give_large_team(desk: *mut RawDesk, source: Source, replicas: i32);
    fn crustacean_team_desk_search(desk: *mut RawDesk) -> RawSearch;
    fn crustacean_team_desk_is_strict(desk: *mut RawDesk) -> i32;
    fn crustacean_team_desk_relent(desk: *mut RawDesk);
    fn crustacean_team_desk_describe(desk: *mut RawDesk, text: Collector<Items<u8>>);
    fn crustacean_team_desk_outlook(desk: *mut RawDesk) -> Outlook;
    fn crustacean_team_desk_give_catch(desk: *mut RawDesk, source: Source);
    fn crustacean_team_desk_give_nothing(desk: *mut RawDesk, source: Source);
    fn crustacean_team_desk_refuse(desk: *mut RawDesk, fault: Outcome);
}

struct FlowDesk {
    host: FlowHost,
    raw: NonNull<RawDesk>,
}

impl Drop for FlowDesk {
    fn drop(&mut self) {
        unsafe { crustacean_team_desk_drop(self.raw.as_ptr()) };
    }
}

impl TeamDesk for FlowDesk {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn settle(&self) -> Operation<()> {
        finished(unsafe { crustacean_team_desk_settle(self.raw.as_ptr()) })
    }

    fn phase(&self) -> Phase {
        let is_preparing = unsafe { crustacean_team_desk_is_preparing(self.raw.as_ptr()) };
        flagged(is_preparing, Phase::Preparing, Phase::Started)
    }

    fn answer_unprepared(&self) {
        unsafe { crustacean_team_desk_answer_unprepared(self.raw.as_ptr()) };
    }

    fn refresh_pivots(&self) {
        unsafe { crustacean_team_desk_refresh_pivots(self.raw.as_ptr()) };
    }

    fn source(&self) -> Source {
        let is_known = unsafe { crustacean_team_desk_knows_source(self.raw.as_ptr()) };
        flagged(is_known, Source::Found, Source::Missing)
    }

    fn stock(&self) -> Stock {
        let has_teams = unsafe { crustacean_team_desk_has_teams(self.raw.as_ptr()) };
        flagged(has_teams, Stock::Filled, Stock::Empty)
    }

    fn replicas(&self) -> Replicas {
        unsafe { crustacean_team_desk_replicas(self.raw.as_ptr()) }
    }

    fn gather(&self, replicas: i32) -> Option<i32> {
        let size = unsafe { crustacean_team_desk_gather(self.raw.as_ptr(), replicas) };
        (size >= 0).then_some(size)
    }

    fn first_shortage(&self, replicas: i32) -> Option<f64> {
        let since = unsafe { crustacean_team_desk_first_shortage(self.raw.as_ptr(), replicas) };
        flagged(since.is_known, Some(since.at), None)
    }

    fn keep_first_shortage(&self, replicas: i32, since: Option<f64>) {
        let since = RawMoment {
            at: since.unwrap_or_default(),
            is_known: i32::from(since.is_some()),
        };
        unsafe {
            crustacean_team_desk_keep_first_shortage(self.raw.as_ptr(), replicas, since);
        }
    }

    fn patience(&self) -> f64 {
        unsafe { crustacean_team_desk_patience(self.raw.as_ptr()) }
    }

    fn mark_short(&self) {
        unsafe { crustacean_team_desk_mark_short(self.raw.as_ptr()) };
    }

    fn give_large_team(&self, source: Source, replicas: i32) {
        unsafe { crustacean_team_desk_give_large_team(self.raw.as_ptr(), source, replicas) };
    }

    fn search(&self) -> Search {
        let search = unsafe { crustacean_team_desk_search(self.raw.as_ptr()) };
        Search {
            catch: flagged(search.has_team, Catch::Team, Catch::Nothing),
            unmeasured: search.unmeasured,
            overlong: search.overlong,
        }
    }

    fn demands(&self) -> Demands {
        let is_strict = unsafe { crustacean_team_desk_is_strict(self.raw.as_ptr()) };
        flagged(is_strict, Demands::Strict, Demands::Usual)
    }

    fn relent(&self) {
        unsafe { crustacean_team_desk_relent(self.raw.as_ptr()) };
    }

    fn description(&self) -> String {
        written(|text| unsafe { crustacean_team_desk_describe(self.raw.as_ptr(), text) })
    }

    fn outlook(&self) -> Outlook {
        unsafe { crustacean_team_desk_outlook(self.raw.as_ptr()) }
    }

    fn give_catch(&self, source: Source) {
        unsafe { crustacean_team_desk_give_catch(self.raw.as_ptr(), source) };
    }

    fn give_nothing(&self, source: Source) {
        unsafe { crustacean_team_desk_give_nothing(self.raw.as_ptr(), source) };
    }

    fn refuse(&self, fault: Fault) {
        unsafe { crustacean_team_desk_refuse(self.raw.as_ptr(), Outcome::from(fault)) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_team_desk_hold(
    desk: NonNull<RawDesk>,
    distributor: ServerId,
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: [distributor.high, distributor.low],
    };
    completion.run::<()>(find_team(FlowDesk { host, raw: desk }))
}
