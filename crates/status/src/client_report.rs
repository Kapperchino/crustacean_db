use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::future::{Either, select};

use crate::json::{Array, Body, Object, Written};

const REPLY_PATIENCE: f64 = 30.0;
const LEADER_PATIENCE: f64 = 2.0;
const IDLE_MARGIN: f64 = 0.00001;
const LIVE_STATES: [&str; 4] = [
    "accepting_commits",
    "all_logs_recruited",
    "storage_recovered",
    "fully_recovered",
];
const OVERWRITTEN: &str = "Verify the cluster file and its parent directory are writable and that the \
cluster file has not been overwritten externally. To change coordinators without manual \
intervention, the cluster file and its containing folder must be writable by all servers and \
clients. If a majority of the coordinators referenced by the old connection string are lost, the \
database will stop working until the correct cluster file is distributed to all processes.";

struct Plain<'a>(&'a str);

impl Written for Plain<'_> {
    fn write_to(&self, body: &mut Body) {
        body.write(b"\"");
        self.0.chars().for_each(|letter| match letter {
            '"' | '\\' => body.write(&[b'\\', letter as u8]),
            letter if letter < ' ' => {
                body.write(format!("\\u{:04x}", u32::from(letter)).as_bytes());
            }
            letter => body.write(letter.encode_utf8(&mut [0; 4]).as_bytes()),
        });
        body.write(b"\"");
    }
}

fn message(name: &str, description: &str) -> Object {
    Object::default()
        .with("name", Plain(name))
        .with("description", Plain(description))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Reachability {
    Unreachable,
    Reachable,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Coordinator {
    pub address: String,
    pub reachability: Reachability,
    pub protocol: Option<u64>,
}

impl Coordinator {
    fn described(&self) -> Object {
        Object::default()
            .with("address", Plain(&self.address))
            .with("reachable", self.reachability == Reachability::Reachable)
            .with_some(
                "protocol",
                self.protocol.map(|protocol| format!("{protocol:016x}")),
            )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Survey {
    pub quorum: Reachability,
    pub coordinators: Vec<Coordinator>,
}

impl Survey {
    fn described(&self) -> Object {
        let coordinators = self
            .coordinators
            .iter()
            .fold(Array::default(), |mut listed, next| {
                listed.push(next.described());
                listed
            });
        Object::default()
            .with("quorum_reachable", self.quorum == Reachability::Reachable)
            .with("coordinators", coordinators)
    }

    fn tolerance(&self) -> i32 {
        let unreachable = self
            .coordinators
            .iter()
            .filter(|coordinator| coordinator.reachability == Reachability::Unreachable)
            .count();
        (self.coordinators.len() as i32 - 1) / 2 - unreachable as i32
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Currency {
    Current,
    Outdated,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tolerance {
    pub data: i32,
    pub availability: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DataHealth {
    Unknown,
    Healthy,
    Unhealthy,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Health {
    pub recovery: Option<Bytes>,
    pub database: Option<bool>,
    pub process_messages: Option<usize>,
    pub data: Option<DataHealth>,
    pub messages: Option<usize>,
}

impl Health {
    fn is_available(&self) -> bool {
        let is_live = self
            .recovery
            .as_ref()
            .is_some_and(|recovery| LIVE_STATES.iter().any(|state| recovery == state));
        is_live && self.database == Some(true)
    }

    fn is_healthy(&self) -> bool {
        self.process_messages == Some(0)
            && self.data == Some(DataHealth::Healthy)
            && self.messages == Some(0)
    }
}

pub trait StatusDesk: 'static {
    type Host: Host;
    type Document;
    fn host(&self) -> &Self::Host;
    fn survey(&self) -> Operation<()>;
    fn surveyed(&self) -> Result<Survey, Fault>;
    fn location(&self) -> String;
    fn check_file(&self) -> Operation<Currency>;
    fn stored_connection(&self) -> Operation<String>;
    fn connection(&self) -> String;
    fn leader(&self) -> Option<String>;
    fn leader_changed(&self) -> Operation<()>;
    fn ask_leader(&self);
    fn replied(&self) -> Operation<Result<(), ErrorCode>>;
    fn tolerance(&self) -> Result<Option<Tolerance>, Fault>;
    fn set_tolerance(&self, tolerance: Tolerance);
    fn health(&self) -> Health;
    fn keep_cluster(&self);
    fn finish(&self, client: &[u8]) -> Self::Document;
}

#[derive(Default)]
struct Report {
    client: Object,
    messages: Array,
    survey: Option<Survey>,
    file: Option<Currency>,
}

impl Report {
    fn say(&mut self, name: &str, description: &str) {
        self.messages.push(message(name, description));
    }

    fn quorum(&self) -> Reachability {
        self.survey
            .as_ref()
            .map_or(Reachability::Unreachable, |survey| survey.quorum)
    }

    fn finished(self, health: &Health) -> Object {
        let is_available = self.file.is_some()
            && self.quorum() == Reachability::Reachable
            && health.is_available();
        let is_healthy =
            is_available && health.is_healthy() && self.file == Some(Currency::Current);
        self.client.with("messages", self.messages).with(
            "database_status",
            Object::default()
                .with("healthy", is_healthy)
                .with("available", is_available),
        )
    }
}

async fn describe_client(desk: &impl StatusDesk, report: &mut Report) -> Result<(), Fault> {
    report.survey = desk.survey().await.and_then(|()| desk.surveyed()).ok();
    let currency = desk.check_file().await?;
    match report.survey.clone() {
        Some(survey) => {
            report.client.put("coordinators", survey.described());
            match survey.quorum {
                Reachability::Reachable => (),
                Reachability::Unreachable => report.messages.push(message(
                    "quorum_not_reachable",
                    "Unable to reach a quorum of coordinators.",
                )),
            }
        }
        None => report.say(
            "status_incomplete_coordinators",
            "Could not fetch coordinator info.",
        ),
    }
    report.client.put(
        "cluster_file",
        Object::default()
            .with("path", Plain(&desk.location()))
            .with("up_to_date", currency == Currency::Current),
    );
    match currency {
        Currency::Current => (),
        Currency::Outdated => {
            let stored = desk.stored_connection().await?;
            let current = desk.connection();
            report.say(
                "incorrect_cluster_file_contents",
                &format!(
                    "Cluster file contents do not match current cluster connection string.\n\
                     The file contains the connection string: {stored}\n\
                     The current connection string is: {current}\n{OVERWRITTEN}"
                ),
            );
        }
    }
    report.file = Some(currency);
    Ok(())
}

async fn describe_cluster(
    desk: &impl StatusDesk,
    report: &mut Report,
    leader: String,
) -> Result<(), Fault> {
    let host = desk.host();
    let expired = host.pause(REPLY_PATIENCE, Priority::DEFAULT_DELAY);
    host.pause(0.0, Priority::DEFAULT_DELAY).await?;
    desk.ask_leader();
    match select(desk.replied(), expired).await {
        Either::Left((replied, _)) => match replied? {
            Ok(()) => adjust_tolerance(desk, report)?,
            Err(ErrorCode::REQUEST_MAYBE_DELIVERED) => report.say(
                "unreachable_cluster_controller",
                &format!(
                    "Unable to communicate with the cluster controller at {leader} to get status."
                ),
            ),
            Err(ErrorCode::SERVER_OVERLOADED) => report.say(
                "server_overloaded",
                "The cluster controller is currently processing too many status requests and is \
                 unable to respond",
            ),
            Err(_) => report.say(
                "status_incomplete_error",
                "Cluster encountered an error fetching status.",
            ),
        },
        Either::Right((expired, _)) => {
            expired?;
            report.say(
                "status_incomplete_timeout",
                "Timed out fetching cluster status.",
            );
        }
    }
    Ok(())
}

fn adjust_tolerance(desk: &impl StatusDesk, report: &Report) -> Result<(), Fault> {
    let most = report.survey.as_ref().map_or(0, Survey::tolerance);
    desk.tolerance()?.into_iter().for_each(|known| {
        desk.set_tolerance(Tolerance {
            data: known.data.min(most),
            availability: known.availability.min(most),
        });
    });
    Ok(())
}

enum Search {
    Known(String),
    Awaited,
    Abandoned,
}

async fn consult_cluster(desk: &impl StatusDesk, report: &mut Report) -> Result<(), Fault> {
    let mut patience = desk.host().pause(LEADER_PATIENCE, Priority::DEFAULT_DELAY);
    let mut search = Search::Awaited;
    while let Search::Awaited = search {
        search = match desk.leader() {
            Some(leader) => Search::Known(leader),
            None => match select(desk.leader_changed(), &mut patience).await {
                Either::Left((changed, _)) => changed.map(|()| Search::Awaited)?,
                Either::Right((expired, _)) => expired.map(|()| Search::Abandoned)?,
            },
        };
    }
    match search {
        Search::Known(leader) => describe_cluster(desk, report, leader).await?,
        Search::Awaited | Search::Abandoned => report.say(
            "no_cluster_controller",
            "Unable to locate a cluster controller within 2 seconds.  Check that there are server \
             processes running.",
        ),
    }
    desk.keep_cluster();
    Ok(())
}

pub async fn fetch_status<D: StatusDesk>(desk: D) -> Result<D::Document, Fault> {
    let mut report = Report::default();
    let asked = desk.host().timer() as i64;
    match describe_client(&desk, &mut report).await {
        Ok(()) if asked == -1 => (),
        Ok(()) => report.client.put("timestamp", asked),
        Err(fault) => {
            desk.host().report(
                Event::error(c"ClientStatusFetchError")
                    .unnamed()
                    .because(fault),
            );
            report.client = Object::default();
            report.say(
                "status_incomplete_client",
                "Could not retrieve client status information.",
            );
        }
    }
    let consulted = match report.quorum() {
        Reachability::Reachable => consult_cluster(&desk, &mut report).await,
        Reachability::Unreachable => Ok(()),
    };
    consulted.unwrap_or_else(|fault| {
        let severity = match fault.code {
            ErrorCode::ALL_ALTERNATIVES_FAILED => Severity::Info,
            _ => Severity::Error,
        };
        desk.host().report(
            Event::new(severity, c"ClusterStatusFetchError")
                .unnamed()
                .because(fault),
        );
        report.say(
            "status_incomplete_cluster",
            "Could not retrieve cluster status information.",
        );
    });
    Ok(desk.finish(&report.finished(&desk.health()).to_text()))
}

pub trait StatusSubscription: 'static {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn longest_idle(&self) -> f64;
    fn last_used(&self) -> f64;
    fn cancel(&self);
}

pub async fn expire_subscription(subscription: impl StatusSubscription) -> Result<(), Fault> {
    let host = subscription.host();
    let due = || subscription.longest_idle() + IDLE_MARGIN + subscription.last_used() - host.now();
    host.pause(due(), Priority::DEFAULT_DELAY).await?;
    while host.now() - subscription.last_used() <= subscription.longest_idle() {
        host.pause(due(), Priority::DEFAULT_DELAY).await?;
    }
    subscription.cancel();
    Ok(())
}
