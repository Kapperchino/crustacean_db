use std::{
    cell::{Cell, RefCell},
    path::Path,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{address::Address, error::ErrorCode};
use crustacean_encryption::json::{Json, Member, Spelling};
use crustacean_native_client::race::first;
use crustacean_native_network::{
    cluster::well_known,
    service::{Interface, Place, Remote},
    station::Native,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    shared::Shared,
};
use crustacean_status::client_report::{
    Coordinator, Currency, DataHealth, Health, Reachability, StatusDesk, Survey, Tolerance,
    fetch_status,
};
use crustacean_wire::interface::{
    cluster::{ClusterInterface, StatusRequest},
    coordination::ProtocolInfoRequest,
};
use futures::{FutureExt, future::pending, try_join};

use crate::{
    database::NativeDatabase,
    errands::{Canvass, smart_quorum},
    record::{Copy, Origin},
};

const PROTOCOL: u64 = 10;
const RETRY: f64 = 0.1;
const SURVEY_PATIENCE: f64 = 2.0;
const SURVEY_FACTOR: f64 = 1.5;
const DATA_LOSS: &str = "max_zone_failures_without_losing_data";
const UNAVAILABILITY: &str = "max_zone_failures_without_losing_availability";

type Answer = Result<(), ErrorCode>;

struct Report {
    canvass: Canvass,
    protocols: Vec<Shared<u64>>,
}

pub struct Desk {
    database: NativeDatabase,
    report: RefCell<Option<Report>>,
    asked: RefCell<Option<ClusterInterface>>,
    reply: RefCell<Option<Shared<Answer>>>,
    found: Rc<RefCell<Json>>,
    is_kept: Cell<bool>,
}

async fn protocol_of(database: NativeDatabase, address: Address) -> Result<u64, Fault> {
    let place = well_known(address, PROTOCOL);
    let remote: Remote<ProtocolInfoRequest> = Remote::at(database.network(), place);
    let ask = || remote.attempt(|reply| ProtocolInfoRequest { reply });
    let mut answer = ask().await;
    while answer.is_err() {
        let host = database.host();
        host.pause_about(RETRY, Priority::DEFAULT_DELAY).await?;
        answer = ask().await;
    }
    answer.map(|answer| answer.version)
}

fn at<'a>(json: &'a Json, path: &[&str]) -> Option<&'a Json> {
    path.iter().try_fold(json, |json, name| json.member(name))
}

fn flag(json: Option<&Json>) -> Option<bool> {
    match json {
        Some(Json::Boolean(flag)) => Some(*flag),
        _ => None,
    }
}

fn has_messages(process: &Json) -> bool {
    let messages = process.member("messages").and_then(Json::as_array);
    messages.is_some_and(|messages| !messages.is_empty())
}

fn with(json: Json, path: &[&str], value: Json) -> Json {
    match path {
        [] => value,
        [name, rest @ ..] => {
            let inner = json
                .member(name)
                .cloned()
                .unwrap_or(Json::Object(Vec::new()));
            put(json, name, with(inner, rest, value))
        }
    }
}

fn put(json: Json, name: &str, value: Json) -> Json {
    let mut members = match json {
        Json::Object(members) => members,
        _ => Vec::new(),
    };
    members.retain(|member| member.name != name.as_bytes());
    members.push(Member {
        name: name.into(),
        value,
    });
    members.sort_by(|left, right| left.name.cmp(&right.name));
    Json::Object(members)
}

impl StatusDesk for Desk {
    type Host = Native;
    type Document = Json;

    fn host(&self) -> &Native {
        self.database.host()
    }

    fn survey(&self) -> Operation<()> {
        let cluster = self.database.record().cluster();
        let canvass = Canvass::begin(&self.database, &cluster);
        let protocols: Vec<Shared<u64>> = cluster
            .coordinators
            .iter()
            .map(|address| Shared::launch(protocol_of(self.database.clone(), *address)))
            .collect();
        let needed = canvass.majority();
        let leaders = canvass.leaders.iter().map(Shared::promised).collect();
        let versions = protocols.iter().map(Shared::promised);
        let host = self.database.host().clone();
        let leaders = smart_quorum(host.clone(), leaders, needed, SURVEY_FACTOR);
        let versions = smart_quorum(host.clone(), versions.collect(), needed, SURVEY_FACTOR);
        self.report.replace(Some(Report { canvass, protocols }));
        async move {
            let answered = async { try_join!(leaders, versions).map(drop) };
            let elapsed = async { host.pause(SURVEY_PATIENCE, Priority::DEFAULT_DELAY).await };
            first(answered, elapsed).await
        }
        .boxed_local()
    }

    fn surveyed(&self) -> Result<Survey, Fault> {
        let Report { canvass, protocols } = self.report.take().ok_or(Fault::INTERNAL)?;
        let answered = canvass.answered();
        let reachable = answered.iter().filter(|answered| **answered).count();
        let reachability = |is_reachable| match is_reachable {
            true => Reachability::Reachable,
            false => Reachability::Unreachable,
        };
        let coordinators = canvass.places.iter().zip(&answered).zip(&protocols);
        Ok(Survey {
            quorum: reachability(reachable >= canvass.majority()),
            coordinators: coordinators
                .map(|((address, answered), protocol)| Coordinator {
                    address: address.to_string(),
                    reachability: reachability(*answered),
                    protocol: protocol.promised().outcome().and_then(Result::ok),
                })
                .collect(),
        })
    }

    fn location(&self) -> String {
        match self.database.record().origin() {
            Origin::Memory => String::new(),
            Origin::File(path) => absolute(path),
        }
    }

    fn check_file(&self) -> Operation<Currency> {
        let currency = match self.database.record().copy() {
            Copy::Current => Currency::Current,
            Copy::Other(_) => Currency::Outdated,
        };
        async move { Ok(currency) }.boxed_local()
    }

    fn stored_connection(&self) -> Operation<String> {
        let stored = match self.database.record().copy() {
            Copy::Current => Some(self.database.record().cluster()),
            Copy::Other(stored) => stored,
        };
        let stored = stored.map(|cluster| cluster.to_string());
        let missing = Fault::genuine(ErrorCode::NO_CLUSTER_FILE_FOUND);
        async move { stored.ok_or(missing) }.boxed_local()
    }

    fn connection(&self) -> String {
        self.database.record().cluster().to_string()
    }

    fn leader(&self) -> Option<String> {
        let elected = self.database.leadership().get()?;
        let controller = elected.controller()?;
        let place = Place::from(&controller.open_database);
        self.asked.replace(Some(controller));
        Some(place.contact.primary.to_string())
    }

    fn leader_changed(&self) -> Operation<()> {
        self.database.leadership().next_change().boxed_local()
    }

    fn ask_leader(&self) {
        let asked = self.asked.borrow().clone();
        let (database, found) = (self.database.clone(), self.found.clone());
        let reply = Shared::launch(async move {
            let controller = asked.ok_or(Fault::INTERNAL)?;
            let place = Place::from(&controller.database_status);
            let controller = Interface::at(database.network(), place);
            let answer = controller
                .attempt(0, |reply| StatusRequest { reply })
                .await
                .map_err(|fault| fault.code);
            let read = answer.and_then(|status| {
                Json::read(status.document.as_bytes(), Spelling::Characters)
                    .map_err(|_| ErrorCode::SERIALIZATION_FAILED)
            });
            Ok(read.map(|status| {
                found.replace(status);
            }))
        });
        self.reply.replace(Some(reply));
    }

    fn replied(&self) -> Operation<Answer> {
        let reply = self.reply.borrow().clone();
        async move {
            match reply {
                Some(reply) => reply.promised().await,
                None => pending().await,
            }
        }
        .boxed_local()
    }

    fn tolerance(&self) -> Result<Option<Tolerance>, Fault> {
        let found = self.found.borrow();
        let number = |name| at(&found, &["fault_tolerance", name]).and_then(Json::as_integer);
        let known = number(DATA_LOSS).zip(number(UNAVAILABILITY));
        Ok(known.map(|(data, availability)| Tolerance { data, availability }))
    }

    fn set_tolerance(&self, tolerance: Tolerance) {
        let number = |number: i32| Json::Integer(number.into());
        let found = self.found.replace(Json::Null);
        let data = ["fault_tolerance", DATA_LOSS];
        let availability = ["fault_tolerance", UNAVAILABILITY];
        let found = with(found, &data, number(tolerance.data));
        let found = with(found, &availability, number(tolerance.availability));
        self.found.replace(found);
    }

    fn health(&self) -> Health {
        let found = self.found.borrow();
        let recovery = at(&found, &["recovery_state", "name"]).and_then(Json::as_text);
        let processes = match found.member("processes") {
            Some(Json::Object(processes)) => Some(processes),
            _ => None,
        };
        let messages = found.member("messages").and_then(Json::as_array);
        let is_known = matches!(*found, Json::Object(_));
        Health {
            recovery: recovery.map(Bytes::copy_from_slice),
            database: flag(found.member("database_available")),
            process_messages: processes.map(|processes| {
                let mut processes = processes.iter();
                usize::from(processes.any(|process| has_messages(&process.value)))
            }),
            data: is_known.then(|| match at(&found, &["data", "state"]) {
                None => DataHealth::Unknown,
                Some(state) => match flag(state.member("healthy")) {
                    Some(false) => DataHealth::Unhealthy,
                    _ => DataHealth::Healthy,
                },
            }),
            messages: is_known.then(|| messages.map_or(0, <[Json]>::len)),
        }
    }

    fn keep_cluster(&self) {
        self.is_kept.set(true);
    }

    fn finish(&self, client: &[u8]) -> Json {
        let client = Json::read(client, Spelling::Characters).unwrap_or(Json::Null);
        let nothing = Json::Object(Vec::new());
        let document = match self.is_kept.get() {
            true => put(nothing, "cluster", self.found.borrow().clone()),
            false => nothing,
        };
        let document = put(document, "client", client);
        match at(&document, &["cluster", "layers", "_valid"]) {
            Some(valid) if *valid != Json::Null => document,
            _ => with(
                document,
                &["cluster", "layers", "_valid"],
                Json::Boolean(false),
            ),
        }
    }
}

fn absolute(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

pub async fn fetch(database: NativeDatabase) -> Result<Json, Fault> {
    fetch_status(Desk {
        database,
        report: RefCell::default(),
        asked: RefCell::default(),
        reply: RefCell::default(),
        found: Rc::new(RefCell::new(Json::Null)),
        is_kept: Cell::default(),
    })
    .await
}

pub async fn document(database: NativeDatabase) -> Result<Bytes, Fault> {
    let status = fetch(database).await?;
    Ok(status.spelled(Spelling::Characters).into())
}
