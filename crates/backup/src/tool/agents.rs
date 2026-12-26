use std::{cell::Cell, rc::Rc};

use bytes::Bytes;
use crustacean_encryption::json::{Json, Member};
use crustacean_runtime::{
    event::Severity,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::FutureExt;

use crate::{
    actor::Actor,
    file::depot::{Keeper, Shop},
    layers::{
        publishing::{Publisher, Reports},
        report::{Files, Replicas, Reporter, Traffic},
    },
    task_bucket::agent::Agent,
    tool::{
        console::Console,
        office::{Office, Requests},
    },
    trace::unsigned,
};

const FILES: &str = "backup";
const SOURCE: &str = "dr_backup";
const DESTINATION: &str = "dr_backup_dest";
const ADDRESS_SECONDS: f64 = 1.0;

type TransactionOf<O> = <<O as Office>::Database as crate::database::Database>::Transaction;

#[derive(Clone, Copy, Debug, PartialEq)]
struct Sample {
    requests: Requests,
    at: f64,
}

impl Requests {
    fn since(self, earlier: Self) -> Self {
        Self {
            failed: self.failed - earlier.failed,
            successful: self.successful - earlier.successful,
            bytes_sent: self.bytes_sent - earlier.bytes_sent,
        }
    }

    fn members(self) -> Vec<Member> {
        [
            ("bytes_sent", self.bytes_sent),
            ("requests_failed", self.failed),
            ("requests_successful", self.successful),
        ]
        .into_iter()
        .map(|(name, number)| Member {
            name: name.into(),
            value: Json::Integer(number.into()),
        })
        .collect()
    }
}

impl Sample {
    const NONE: Self = Self {
        requests: Requests {
            failed: 0,
            successful: 0,
            bytes_sent: 0,
        },
        at: 0.0,
    };

    fn traffic_since(self, earlier: Self) -> Traffic {
        let recent = self.requests.since(earlier.requests);
        let speed = (earlier.at > 0.0).then(|| Member {
            name: b"bytes_per_second".to_vec(),
            value: Json::Real(recent.bytes_sent as f64 / (self.at - earlier.at)),
        });
        let mut members: Vec<Member> = recent.members().into_iter().chain(speed).collect();
        members.sort_by(|one, other| one.name.cmp(&other.name));
        Traffic {
            total: Json::Object(self.requests.members()),
            recent: members,
        }
    }
}

enum Subject<O: Office> {
    Files { last: Cell<Sample> },
    Replicas { destination: O::Database },
}

struct Account<O: Office> {
    office: O,
    database: O::Database,
    subject: Subject<O>,
    pause_key: Bytes,
    layer: &'static str,
    id: String,
    address: String,
}

struct Accounts<O: Office>(Rc<Account<O>>);

impl<O: Office> Account<O> {
    async fn report(&self, transaction: &TransactionOf<O>) -> Result<Bytes, Fault> {
        let host = self.office.host();
        let reporter = Reporter {
            host,
            layer: self.layer,
            id: &self.id,
            vitals: self.office.vitals(&self.database, &self.address),
            versions_per_second: self.office.knobs().versions_per_second,
        };
        match &self.subject {
            Subject::Files { last } => {
                let sample = Sample {
                    requests: self.office.requests(),
                    at: host.now(),
                };
                let files = Files {
                    traffic: sample.traffic_since(last.replace(sample)),
                    pause_key: &self.pause_key,
                };
                reporter.files(transaction, files).await
            }
            Subject::Replicas { destination } => {
                let replicas = Replicas {
                    destination,
                    pause_key: &self.pause_key,
                };
                reporter.replicas(transaction, replicas).await
            }
        }
    }
}

impl<O: Office> Reports<TransactionOf<O>> for Accounts<O> {
    fn report(&self, transaction: &TransactionOf<O>) -> Operation<Bytes> {
        let (account, transaction) = (self.0.clone(), transaction.clone());
        async move { account.report(&transaction).await }.boxed_local()
    }
}

struct Publication<O: Office> {
    office: O,
    database: O::Database,
    subject: Subject<O>,
    pause_key: Bytes,
    layer: &'static str,
    id: String,
    pace: Rc<Cell<f64>>,
}

impl<O: Office> Publication<O> {
    async fn run(self) -> Result<(), Fault> {
        let Self {
            office,
            database,
            subject,
            pause_key,
            layer,
            id,
            pace,
        } = self;
        let address = address_towards(&office, &database).await?;
        let accounts = Accounts(Rc::new(Account {
            office: office.clone(),
            database: database.clone(),
            subject,
            pause_key,
            layer,
            id: id.clone(),
            address,
        }));
        let publisher = Publisher {
            host: office.host(),
            database: &database,
            reports: &accounts,
            layer,
            id: &id,
            rhythm: office.knobs().rhythm,
            pace: &pace,
        };
        publisher.run().await
    }
}

async fn address_towards<O: Office>(office: &O, database: &O::Database) -> Result<String, Fault> {
    let mut address = office.address_towards(database);
    while let Err(fault) = address {
        let event = unsigned(Severity::Warning, c"AgentCouldNotDetermineLocalIP");
        office.host().report(event.because(fault));
        let paused = office
            .host()
            .pause(ADDRESS_SECONDS, Priority::DEFAULT_DELAY);
        paused.await?;
        address = office.address_towards(database);
    }
    address
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Trade {
    Files,
    Replicas,
}

impl Trade {
    fn event(self) -> &'static std::ffi::CStr {
        match self {
            Self::Files => c"BA_runAgent",
            Self::Replicas => c"DA_runAgent",
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Files => "backup agent",
            Self::Replicas => "DR agent",
        }
    }
}

async fn work<O: Office, K: Keeper<Host = O::Host, Database = O::Database>>(
    office: &O,
    shop: &Shop<K>,
    database: &O::Database,
    trade: Trade,
    pace: &Rc<Cell<f64>>,
) -> Result<(), Fault> {
    let knobs = office.knobs();
    let attempt = || {
        let agent = Agent {
            workshop: shop.depot.clone(),
            bucket: shop.bucket.clone(),
            database: database.clone(),
        };
        let pace = pace.clone();
        agent.work(move || pace.get(), knobs.tasks as usize)
    };
    let mut worked = attempt().await;
    while let Some(fault) = worked.err().filter(|fault| *fault != Fault::CANCELLED) {
        let event = unsigned(Severity::Error, trade.event());
        office.host().report(event.because(fault));
        let terminal = office.terminal();
        let (name, reason) = (trade.name(), terminal.reason(fault));
        terminal.complain(&format!(
            "ERROR: {name} encountered fatal error `{reason}'\n"
        ));
        let paused = office
            .host()
            .pause(knobs.spin_seconds, Priority::DEFAULT_DELAY);
        paused.await?;
        worked = attempt().await;
    }
    worked
}

fn first_pace(office: &impl Office) -> Rc<Cell<f64>> {
    Rc::new(Cell::new(1.0 / office.knobs().rhythm.polls_per_second))
}

pub async fn run_backups<O: Office>(office: &O, database: &O::Database) -> Result<(), Fault> {
    let pace = first_pace(office);
    let shop = office.files();
    let publication = Publication {
        office: office.clone(),
        database: database.clone(),
        subject: Subject::Files {
            last: Cell::new(Sample::NONE),
        },
        pause_key: shop.bucket.pause_key(),
        layer: FILES,
        id: office.agent_id().to_string(),
        pace: pace.clone(),
    };
    let _publishing = Actor::launch(publication.run());
    work(office, &shop, database, Trade::Files, &pace).await
}

pub async fn run_replicas<O: Office>(
    office: &O,
    source: &O::Database,
    copy: &O::Database,
) -> Result<(), Fault> {
    let pace = first_pace(office);
    let shop = office.mirror(source);
    let id = office.agent_id().to_string();
    let publish = |database: &O::Database, layer| {
        let publication = Publication {
            office: office.clone(),
            database: database.clone(),
            subject: Subject::Replicas {
                destination: copy.clone(),
            },
            pause_key: shop.bucket.pause_key(),
            layer,
            id: id.clone(),
            pace: pace.clone(),
        };
        Actor::launch(publication.run())
    };
    let _publishing = [publish(source, SOURCE), publish(copy, DESTINATION)];
    work(office, &shop, copy, Trade::Replicas, &pace).await
}
