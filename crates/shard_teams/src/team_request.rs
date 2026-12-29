use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation, Setting},
};

use crate::tracker::Answer;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Source {
    Missing,
    Found,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Preparing,
    Started,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stock {
    Empty,
    Filled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Replicas {
    pub wanted: i32,
    pub usual: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Catch {
    Nothing,
    Team,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Search {
    pub catch: Catch,
    pub unmeasured: i64,
    pub overlong: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Demands {
    Usual,
    Strict,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Outlook {
    pub healthy_teams: i64,
    pub cpu: f64,
    pub space: f64,
    pub heeds_queues: Answer,
}

pub trait TeamDesk: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn settle(&self) -> Operation<()>;
    fn phase(&self) -> Phase;
    fn answer_unprepared(&self);
    fn refresh_pivots(&self);
    fn source(&self) -> Source;
    fn stock(&self) -> Stock;
    fn replicas(&self) -> Replicas;

    fn gather(&self, replicas: i32) -> Option<i32>;
    fn first_shortage(&self, replicas: i32) -> Option<f64>;
    fn keep_first_shortage(&self, replicas: i32, since: Option<f64>);
    fn patience(&self) -> f64;
    fn mark_short(&self);
    fn give_large_team(&self, source: Source, replicas: i32);

    fn search(&self) -> Search;
    fn demands(&self) -> Demands;
    fn relent(&self);
    fn description(&self) -> String;
    fn outlook(&self) -> Outlook;
    fn give_catch(&self, source: Source);
    fn give_nothing(&self, source: Source);
    fn refuse(&self, fault: Fault);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Response {
    Postponed,
    Given,
}

pub async fn find_team(desk: impl TeamDesk) -> Result<(), Fault> {
    let found = pursue(&desk).await;
    if let Err(fault) = found {
        desk.refuse(fault);
    }
    found
}

async fn pursue(desk: &impl TeamDesk) -> Result<(), Fault> {
    let mut response = Response::Postponed;
    while response == Response::Postponed {
        desk.settle().await?;
        response = respond(desk);
    }
    Ok(())
}

fn respond(desk: &impl TeamDesk) -> Response {
    match desk.phase() {
        Phase::Preparing => {
            desk.answer_unprepared();
            Response::Given
        }
        Phase::Started => {
            desk.refresh_pivots();
            let source = desk.source();
            match desk.stock() {
                Stock::Empty => give_nothing(desk, source),
                Stock::Filled => respond_with_size(desk, source),
            }
        }
    }
}

fn give_nothing(desk: &impl TeamDesk, source: Source) -> Response {
    desk.give_nothing(source);
    Response::Given
}

fn respond_with_size(desk: &impl TeamDesk, source: Source) -> Response {
    let Replicas { wanted, usual } = desk.replicas();
    match wanted > usual {
        true => respond_with_large_team(desk, source, wanted),
        false => respond_with_team(desk, source),
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Harvest {
    Complete,
    Awaited,
    Partial,
    Hopeless { missing_for: f64 },
}

fn harvest(desk: &impl TeamDesk, replicas: i32) -> Harvest {
    let size = desk.gather(replicas);
    match size.is_some_and(|size| size >= replicas) {
        true => {
            desk.keep_first_shortage(replicas, None);
            Harvest::Complete
        }
        false => {
            let now = desk.host().now();
            let since = desk.first_shortage(replicas).unwrap_or(now);
            desk.keep_first_shortage(replicas, Some(since));
            let missing_for = now - since;
            match (missing_for < desk.patience(), size) {
                (true, _) => Harvest::Awaited,
                (false, Some(_)) => Harvest::Partial,
                (false, None) => Harvest::Hopeless { missing_for },
            }
        }
    }
}

fn respond_with_large_team(desk: &impl TeamDesk, source: Source, replicas: i32) -> Response {
    match harvest(desk, replicas) {
        Harvest::Complete => {
            desk.give_large_team(source, replicas);
            Response::Given
        }
        Harvest::Awaited => give_nothing(desk, source),
        Harvest::Partial => {
            desk.mark_short();
            desk.give_large_team(source, replicas);
            Response::Given
        }
        Harvest::Hopeless { missing_for } => {
            desk.mark_short();
            desk.host().report(
                Event::new(Severity::Alarm, c"LargeTeamNotFound")
                    .once_per_second()
                    .detail(c"Replicas", i64::from(replicas))
                    .detail(c"StorageTeamSize", i64::from(desk.replicas().usual))
                    .detail(c"LargeTeamDiff", missing_for),
            );
            respond_with_team(desk, source)
        }
    }
}

fn respond_with_team(desk: &impl TeamDesk, source: Source) -> Response {
    let search = desk.search();
    match (desk.host().setting(), search.catch) {
        (Setting::Simulated, Catch::Nothing) => report_empty(desk, search),
        (Setting::Real, _) | (_, Catch::Team) => {}
    }
    match (search.catch, desk.demands()) {
        (Catch::Nothing, Demands::Strict) => {
            desk.relent();
            desk.host().report(
                Event::new(Severity::Warning, c"GetTeamRetry")
                    .detail(c"OldStorageQueueAware", 0_i64)
                    .detail(c"OldWantTrueBestIfMoveout", 0_i64),
            );
            Response::Postponed
        }
        (Catch::Nothing, Demands::Usual) => give_nothing(desk, source),
        (Catch::Team, _) => {
            desk.give_catch(source);
            Response::Given
        }
    }
}

fn report_empty(desk: &impl TeamDesk, search: Search) {
    let event = Event::new(Severity::Debug, c"GetTeamReturnEmpty").unnamed();
    desk.host().mention(event, |event| {
        let outlook = desk.outlook();
        event
            .detail(c"Request", desk.description())
            .detail(c"HealthyTeams", outlook.healthy_teams)
            .detail(c"PivotCPU", outlook.cpu)
            .detail(c"PivotDiskSpace", outlook.space)
            .detail(c"StorageQueueAware", outlook.heeds_queues)
            .detail(c"NumSkippedSSFailedGetQueueLength", search.unmeasured)
            .detail(c"NumSkippedSSQueueTooLong", search.overlong)
    });
}
