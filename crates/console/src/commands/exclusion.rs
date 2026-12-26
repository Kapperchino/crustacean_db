use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction, persevere};
use crustacean_core::{address::Address, error::ErrorCode, key::KeyRange};
use crustacean_management::{
    exclusion::{
        COMMANDED, Exclusion, LOCALITY, Patience, Place as Locality, SERVERS, Verdict as Sentence,
        at,
    },
    office::Office,
    replication::Surveyor,
    staff::{Staff, Worker, every, workers},
};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
};
use futures::future::try_join;

use crate::{
    alarm::Alarm,
    commands::{
        attempts::{MOST_ROWS, attempt, attempt_and_describe},
        coordinators::PROCESSES,
        inclusion::{Unknown, below, whole},
    },
    desk::{Desk, Place, Verdict},
};

const IN_PROGRESS: &str = "in_progress_exclusion";
const FORCE: &str = "/force";
const COMMANDER: &[Privilege] = &[Privilege::SpecialWrites, Privilege::FirstInLine];
const READER: &[Privilege] = &[
    Privilege::ReadSystemKeys,
    Privilege::FirstInLine,
    Privilege::LockAware,
];
const NOBODY: &str = "There are currently no servers or localities excluded from the database.\n\
                      To learn how to exclude a server, type `help exclude'.\n";
const EXCLUDED_ADVICE: &str = "To find out whether it is safe to remove one or more of these\n\
                               servers from the cluster, type `exclude <addresses>'.\n\
                               To return one of these servers to the cluster, type `include \
                               <addresses>'.\n";
const FAILED_ADVICE: &str =
    "To return one of these servers to the cluster, type `include failed <addresses>'.\n";
const NO_SPACE: &str =
    "Type `exclude FORCE <ADDRESS...>' to exclude without checking free space.\n";
const UNSAFE: &str =
    "Type `exclude FORCE failed <ADDRESS...>' to exclude without performing safety checks.\n";
const WAITING: &str = "Waiting for state to be removed from all excluded servers. This may take a while.\n\
     (Interrupting this wait with CTRL+C will not cancel the data movement.)\n";
const NOTHING_NAMED: &str =
    "ERROR: At least one valid network endpoint address or a locality must be provided\n";
const COORDINATOR_ADVICE: &str = "Type `help coordinators' for information on how to change the\n\
                                  cluster's coordination servers before removing them.\n";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Caution {
    Checked,
    Forced,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Banishment {
    sentence: Sentence,
    caution: Caution,
    patience: Patience,
    servers: Vec<Exclusion>,
    localities: Vec<Bytes>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Reach {
    exclusions: BTreeSet<Exclusion>,
    unmatched: Vec<Bytes>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Absent,
    Serving,
    Gone,
}

struct Population<W: Worker> {
    workers: Vec<W>,
    listings: Vec<Bytes>,
}

impl Banishment {
    const NOBODY: Self = Self {
        sentence: Sentence::Excluded,
        caution: Caution::Checked,
        patience: Patience::UntilExcluded,
        servers: Vec::new(),
        localities: Vec::new(),
    };

    fn read(host: &impl Host, words: &[Bytes]) -> Result<Self, Unknown> {
        words.iter().try_fold(Self::NOBODY, |mut order, word| {
            let is_locality = word.starts_with(LOCALITY) && word.contains(&b':');
            match (&word[..], is_locality) {
                (b"FORCE", _) => order.caution = Caution::Forced,
                (b"no_wait", _) => order.patience = Patience::Once,
                (b"failed", _) => order.sentence = Sentence::Failed,
                (_, true) => order.localities.push(word.clone()),
                (_, false) => order.servers.push(Unknown::or_server(host, word)?),
            }
            Ok(order)
        })
    }

    fn is_empty(&self) -> bool {
        self.servers.is_empty() && self.localities.is_empty()
    }

    fn command(&self, transaction: &impl Transaction) -> Result<(), Fault> {
        let servers = self.servers.iter().map(|server| server.to_string().into());
        let subjects: [(&str, Vec<Bytes>); 2] = [
            (self.sentence.servers(), servers.collect()),
            (self.sentence.localities(), self.localities.clone()),
        ];
        subjects.iter().try_for_each(|(list, names)| {
            if self.caution == Caution::Forced && !names.is_empty() {
                let force = [COMMANDED, b"options/", list.as_bytes(), FORCE.as_bytes()].concat();
                transaction.set(&force, b"")?;
            }
            names
                .iter()
                .try_for_each(|name| transaction.set(&below(list, name), b""))
        })
    }
}

impl<W: Worker> Population<W> {
    async fn fetch<D: Desk>(desk: &D) -> Result<Population<<D::Host as Staff>::Worker>, Fault> {
        let present = attempt(desk, READER, async |transaction| {
            workers(desk.host(), transaction)
                .await
                .inspect_err(|fault| {
                    warn(
                        desk,
                        Event::new(Severity::Warning, c"GetWorkersError"),
                        fault,
                    )
                })
        });
        let listings = attempt(desk, READER, async |transaction| {
            let range = KeyRange::starting_with(SERVERS.into());
            let rows = transaction.scan(&range, MOST_ROWS).await;
            rows.inspect_err(|fault| {
                let event = Event::new(Severity::Warning, c"GetStorageServerInterfacesError");
                warn(desk, event, fault);
            })
        });
        let (workers, listings) = try_join(present, listings).await?;
        let listings = every(desk.host(), listings)?.into_iter();
        Ok(Population {
            workers,
            listings: listings.map(|(_, listing)| listing).collect(),
        })
    }

    fn stores_at<D: Desk>(&self, desk: &D, locality: &[u8]) -> Result<Vec<Exclusion>, Fault> {
        let place = Locality::from(locality);
        let stores = self.listings.iter().map(|listing| {
            let contact = desk.host().contact(listing)?;
            Ok((contact.primary, (contact, listing)))
        });
        let stores: BTreeMap<Address, _> = stores.collect::<Result<_, Fault>>()?;
        let addresses = stores.into_values().map(|(contact, listing)| {
            let value = desk.host().attribute(listing, &place.name)?;
            let is_there = value.as_ref() == Some(&place.value);
            let addresses = [Some(contact.primary), contact.secondary]
                .into_iter()
                .flatten();
            Ok(addresses.filter(move |_| is_there))
        });
        let addresses: Vec<_> = addresses.collect::<Result<_, Fault>>()?;
        Ok(addresses
            .into_iter()
            .flatten()
            .map(|address| Exclusion::of(&address))
            .collect())
    }

    fn reach<D: Desk>(&self, desk: &D, order: &Banishment) -> Result<Reach, Fault> {
        let nobody = Reach {
            exclusions: order.servers.iter().copied().collect(),
            unmatched: Vec::new(),
        };
        order.localities.iter().try_fold(nobody, |mut reach, name| {
            let stores = self.stores_at(desk, name)?;
            let found: Vec<Exclusion> = at(&self.workers, name).chain(stores).collect();
            match found.is_empty() {
                true => reach.unmatched.push(name.clone()),
                false => reach.exclusions.extend(found),
            }
            Ok(reach)
        })
    }

    fn state_of(&self, exclusion: &Exclusion, serving: &[Exclusion]) -> State {
        let covers = |server: &Exclusion| exclusion.excludes(&server.address());
        let is_present = self
            .workers
            .iter()
            .any(|worker| exclusion.excludes(&worker.address()));
        match (is_present, serving.iter().any(covers)) {
            (false, _) => State::Absent,
            (true, true) => State::Serving,
            (true, false) => State::Gone,
        }
    }
}

fn warn<D: Desk>(desk: &D, event: Event, fault: &Fault) {
    desk.host()
        .report(event.by(Reporter::Nobody).because(*fault));
}

async fn names<D: Desk>(desk: &D, list: &str) -> Result<Vec<String>, Fault> {
    let range = whole(list)?;
    let rows = attempt(desk, &[], async |transaction| {
        transaction.properties(&range, MOST_ROWS).await
    });
    let rows = rows.await?.complete()?;
    let named = |key: &Bytes| String::from_utf8_lossy(&key[range.begin().len()..]).into_owned();
    Ok(rows.iter().map(|row| named(&row.key)).collect())
}

async fn members<D: Desk>(desk: &D, sentence: Sentence) -> Result<Vec<String>, Fault> {
    let servers = names(desk, sentence.servers()).await?;
    let localities = names(desk, sentence.localities()).await?;
    Ok([servers, localities].concat())
}

fn section(title: &str, members: &[String], advice: &str) -> String {
    let count = members.len();
    let rows: String = members
        .iter()
        .map(|member| format!("  {member}\n"))
        .collect();
    let advice = match members.is_empty() {
        true => "",
        false => advice,
    };
    format!(
        "There are currently {count} servers or localities {title} the database:\n{rows}{advice}"
    )
}

async fn list<D: Desk>(desk: &D) -> Result<Verdict, Fault> {
    let excluded = members(desk, Sentence::Excluded).await?;
    let failed = members(desk, Sentence::Failed).await?;
    desk.tell(&match excluded.is_empty() && failed.is_empty() {
        true => NOBODY.to_owned(),
        false => {
            let excluded = section("being excluded from", &excluded, EXCLUDED_ADVICE);
            let failed = section("marked as failed in", &failed, FAILED_ADVICE);
            format!("{excluded}\n{failed}")
        }
    });
    Ok(Verdict::Done)
}

fn refusal(complaint: &str) -> String {
    let end = complaint.len().saturating_sub(1);
    let (reason, last_line) = match complaint[..end].rfind('\n') {
        Some(at) => (&complaint[..at], &complaint[at + 1..]),
        None => (complaint, complaint),
    };
    let advice = match last_line.contains("free space") {
        true => NO_SPACE,
        false => UNSAFE,
    };
    format!("{reason}\n{advice}")
}

async fn command<D: Desk>(desk: &D, order: &Banishment) -> Result<Verdict, Fault> {
    attempt_and_describe(desk, COMMANDER, refusal, async |transaction| {
        order.command(transaction)?;
        transaction.commit().await.inspect_err(|fault| {
            if fault.code != ErrorCode::SPECIAL_KEYS_API_FAILURE {
                let event = Event::new(Severity::Warning, c"ExcludeServersAndLocalitiesError");
                warn(desk, event, fault);
            }
        })?;
        Ok(Verdict::Done)
    })
    .await
}

async fn follow_up<D: Desk>(
    desk: &D,
    transaction: &impl Transaction,
    exclusions: &BTreeSet<Exclusion>,
    patience: Patience,
) -> Result<Option<Vec<Exclusion>>, Fault> {
    let range = whole(IN_PROGRESS)?;
    let rows = transaction.properties(&range, MOST_ROWS).await?;
    let rows = rows.complete()?;
    let servers = rows.iter().map(|row| {
        Exclusion::of_server(&row.key[range.begin().len()..])
            .ok_or_else(|| Fault::violated("an exclusion in progress has an address"))
    });
    let servers: Vec<Exclusion> = servers.collect::<Result<_, Fault>>()?;
    let is_serving = servers.iter().any(|server| {
        let address = server.address();
        exclusions
            .iter()
            .any(|exclusion| exclusion.excludes(&address))
    });
    match (is_serving, patience) {
        (false, _) => Ok(Some(Vec::new())),
        (true, Patience::Once) => Ok(Some(servers)),
        (true, Patience::UntilExcluded) => {
            let pause = desk.host().pause_about(1.0, Priority::DEFAULT_DELAY);
            pause.await?;
            Ok(None)
        }
    }
}

async fn await_exclusion<D: Desk>(
    desk: &D,
    exclusions: &BTreeSet<Exclusion>,
    patience: Patience,
) -> Result<Vec<Exclusion>, Fault> {
    let transaction = desk.begin(Place::Cluster);
    COMMANDER
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    let mut serving = None;
    while serving.is_none() {
        serving = persevere(&transaction, &[], async |transaction| {
            let progress = follow_up(desk, transaction, exclusions, patience).await;
            progress.inspect_err(|fault| {
                let event = Event::new(Severity::Warning, c"CheckForExcludingServersError");
                warn(desk, event, fault);
            })
        })
        .await?;
    }
    Ok(serving.unwrap_or_default())
}

fn describe<D: Desk>(desk: &D, exclusion: &Exclusion, state: State) {
    let is_machine = exclusion.port == 0;
    let (whole, kind, kinds, space) = match is_machine {
        true => ("(Whole machine)", "machine", "machines", ""),
        false => ("", "process", "processes", " "),
    };
    match state {
        State::Absent => desk.warn(&format!(
            "  {exclusion}{whole}  ---- WARNING: Missing from cluster!{space}Be sure that you excluded \
             the correct {kinds} before removing them from the cluster!\n"
        )),
        State::Serving => desk.warn(&format!(
            "  {exclusion}{whole}  ---- WARNING: Exclusion in progress! It is not safe to remove this \
             {kind} from the cluster\n"
        )),
        State::Gone => desk.tell(&format!(
            "  {exclusion}{whole}  ---- Successfully excluded. It is now safe to remove this {kind} \
             from the cluster.\n"
        )),
    }
}

async fn warn_about_coordinators<D: Desk>(
    desk: &D,
    exclusions: &BTreeSet<Exclusion>,
) -> Result<(), Fault> {
    let coordinators = attempt(desk, &[], async |transaction| {
        let found = transaction.property(PROCESSES).await;
        found.inspect_err(|fault| {
            let event = Event::new(Severity::Warning, c"CheckForCoordinatorsError");
            warn(desk, event, fault);
        })
    })
    .await?
    .ok_or_else(|| Fault::violated("a cluster has coordinators"))?;
    let is_excluded = |text: &&[u8]| {
        let server = Exclusion::of_server(text);
        server.is_some_and(|server| {
            let machine = Exclusion { port: 0, ..server };
            exclusions.contains(&server) || exclusions.contains(&machine)
        })
    };
    let excluded: Vec<&[u8]> = coordinators
        .split(|byte| *byte == b',')
        .filter(is_excluded)
        .collect();
    excluded.iter().for_each(|coordinator| {
        let coordinator = String::from_utf8_lossy(coordinator);
        desk.warn(&format!("WARNING: {coordinator} is a coordinator!\n"));
    });
    if !excluded.is_empty() {
        desk.tell(COORDINATOR_ADVICE);
    }
    Ok(())
}

async fn banish<D: Desk>(
    desk: &D,
    alarm: &mut Alarm<D>,
    population: Population<<D::Host as Staff>::Worker>,
    order: &Banishment,
) -> Result<Verdict, Fault> {
    let Reach {
        exclusions,
        unmatched,
    } = population.reach(desk, order)?;
    match command(desk, order).await? {
        Verdict::Done => {
            match order.patience {
                Patience::UntilExcluded => desk.tell(WAITING),
                Patience::Once => {}
            }
            alarm.silence();
            let serving = await_exclusion(desk, &exclusions, order.patience).await?;
            exclusions.iter().for_each(|exclusion| {
                describe(desk, exclusion, population.state_of(exclusion, &serving));
            });
            unmatched.iter().for_each(|locality| {
                let locality = String::from_utf8_lossy(locality);
                desk.warn(&format!(
                    "  {locality}  ---- WARNING: Currently no servers found with this locality \
                     match! Be sure that you excluded the correct locality.\n"
                ));
            });
            warn_about_coordinators(desk, &exclusions).await?;
            Ok(Verdict::Done)
        }
        refused => Ok(refused),
    }
}

pub async fn run<D: Desk>(
    desk: &D,
    alarm: &mut Alarm<D>,
    words: &[Bytes],
) -> Result<Verdict, Fault> {
    match words {
        [_] => list(desk).await,
        _ => {
            let population = Population::<<D::Host as Staff>::Worker>::fetch(desk).await?;
            match Banishment::read(desk.host(), &words[1..]) {
                Err(unknown) => {
                    unknown.explain(desk);
                    Ok(Verdict::Done)
                }
                Ok(order) if order.is_empty() => {
                    desk.warn(NOTHING_NAMED);
                    Ok(Verdict::Failed)
                }
                Ok(order) => banish(desk, alarm, population, &order).await,
            }
        }
    }
}
