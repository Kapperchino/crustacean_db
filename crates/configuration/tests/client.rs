mod council;

use std::{
    cell::Cell,
    rc::Rc,
    sync::atomic::{AtomicUsize, Ordering},
};

use bytes::Bytes;
use council::{
    Council, TIMED_OUT,
    post::{
        self, knob,
        town::{BROKEN, Mood, Town, for_each_seed},
    },
};
use crustacean_configuration::{
    client::{
        Catalogue, ConfigTransaction,
        draft::{Amendment, Proposal},
        nodes::{
            Dictionary, Directory, Errand, Node, Nodes, Patience, Readers, Residence, Setting,
        },
        quorum::QuorumTransaction,
        single::SingleTransaction,
    },
    followers::{Listener, News, Origin, Reading},
    generation::Generation,
    key::ConfigKey,
    mutation::{Change, Mutation},
    paxos::{Pace, PaxosConsumer},
    transactions::{Commit, Lookup, Session, TransactionRequest},
};
use crustacean_coordination::codec::Coded;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    tasks::TaskId,
};
use futures::future::ready;

const UNREST: f64 = 120.0;
const COUNTER: Bytes = Bytes::from_static(b"counter");
const CONFLICT: Fault = Fault::genuine(ErrorCode::NOT_COMMITTED);
const UNCERTAIN: Fault = Fault::genuine(ErrorCode::COMMIT_UNKNOWN_RESULT);
const MOVED: Fault = Fault::genuine(ErrorCode::COORDINATORS_CHANGED);
const PATIENCE: Patience = Patience {
    opening: council::PATIENCE,
    longest_pause: 1.0,
};

fn opened(mut document: Bytes) -> Mutation {
    let key = ConfigKey::read(&mut document).expect("a document holds a key");
    let value: Option<Bytes> = Option::read(&mut document).expect("a document holds a value");
    let text = |value: Bytes| String::from_utf8_lossy(&value).into_owned();
    let change = value.map_or(Change::Clear, |value| Change::Set(knob(text(value))));
    post::mutation(key, change)
}

struct Lexicon(Town);

impl Lexicon {
    fn amendment(name: &Bytes, change: Change) -> Amendment {
        let key = ConfigKey {
            class: None,
            knob: name.clone(),
        };
        let document = post::mutation(key, change).document;
        Amendment {
            size: document.len() as i64,
            document,
        }
    }
}

impl Dictionary for Lexicon {
    type Host = Town;

    fn host(&self) -> &Town {
        &self.0
    }

    fn patience(&self) -> Patience {
        PATIENCE
    }

    fn key(&self, name: &Bytes) -> Result<ConfigKey, Fault> {
        Ok(ConfigKey {
            class: None,
            knob: name.clone(),
        })
    }

    fn setting(&self, name: &Bytes, value: &Bytes) -> Result<Amendment, Fault> {
        let value = knob(String::from_utf8_lossy(value).into_owned());
        Ok(Self::amendment(name, Change::Set(value)))
    }

    fn clearing(&self, name: &Bytes) -> Result<Amendment, Fault> {
        Ok(Self::amendment(name, Change::Clear))
    }
}

#[derive(Clone)]
struct Chamber {
    council: Council,
    members: Vec<usize>,
}

impl Chamber {
    fn of(council: &Council) -> Self {
        Self {
            council: council.clone(),
            members: (0..council.nodes.len()).collect(),
        }
    }

    fn session(&self, generation: Generation) -> Session {
        Session {
            coordinators: self.council.coordinators,
            generation,
        }
    }
}

impl Readers for Chamber {
    fn value(&self, generation: Generation, key: &ConfigKey) -> Operation<Option<Setting>> {
        let member = self.council.some_reader(&self.members);
        let lookup = Lookup {
            session: self.session(generation),
            key: key.clone(),
        };
        let answer = self.council.ask(member, move |node| {
            node.transact(lookup, TransactionRequest::Get)
        });
        Box::pin(async move {
            let found = answer.await?;
            Ok(found.map(|knob| Setting {
                packed: knob.text.clone(),
                text: knob.text,
            }))
        })
    }

    fn names(&self, generation: Generation, _: &Catalogue) -> Operation<Vec<Bytes>> {
        let member = self.council.some_reader(&self.members);
        let session = self.session(generation);
        self.council.ask(member, move |node| {
            node.transact(session, TransactionRequest::Classes)
        })
    }
}

impl Nodes for Chamber {
    type Readers = Self;

    fn count(&self) -> usize {
        self.members.len()
    }

    fn residence(&self) -> Residence {
        Residence::Current
    }

    fn open(&self, node: usize, seen: Option<Version>) -> Operation<Generation> {
        let coordinators = self.council.coordinators;
        self.council
            .ask(node, move |node| node.begin(coordinators, seen))
    }

    fn commit(&self, node: usize, proposal: &Proposal) -> Operation<()> {
        let commit = Commit {
            session: self.session(proposal.generation),
            mutations: proposal.amendments.iter().cloned().map(opened).collect(),
            annotation: proposal.annotation.clone(),
        };
        self.council.ask(node, move |node| {
            node.transact(commit, TransactionRequest::Commit)
        })
    }

    fn gather(&self, readers: &[usize], _: Errand) -> Operation<Self> {
        Box::pin(ready(Ok(Self {
            council: self.council.clone(),
            members: readers.to_vec(),
        })))
    }
}

impl Node for Chamber {
    fn open(&self) -> Operation<Generation> {
        Nodes::open(self, 0, None)
    }

    fn commit(&self, proposal: &Proposal) -> Operation<()> {
        Nodes::commit(self, 0, proposal)
    }
}

struct Registry {
    lexicon: Lexicon,
    chamber: Chamber,
}

impl Registry {
    fn of(council: &Council) -> Self {
        Self {
            lexicon: Lexicon(council.town.clone()),
            chamber: Chamber::of(council),
        }
    }
}

impl Dictionary for Registry {
    type Host = Town;

    fn host(&self) -> &Town {
        self.lexicon.host()
    }

    fn patience(&self) -> Patience {
        self.lexicon.patience()
    }

    fn key(&self, name: &Bytes) -> Result<ConfigKey, Fault> {
        self.lexicon.key(name)
    }

    fn setting(&self, name: &Bytes, value: &Bytes) -> Result<Amendment, Fault> {
        self.lexicon.setting(name, value)
    }

    fn clearing(&self, name: &Bytes) -> Result<Amendment, Fault> {
        self.lexicon.clearing(name)
    }
}

impl Directory for Registry {
    type Nodes = Chamber;

    fn nodes(&self) -> Chamber {
        self.chamber.clone()
    }
}

struct Nobody;

impl Listener for Nobody {
    fn adopt(&self, _: Reading) {}
    fn extend(&self, _: News<'_>, _: Vec<Bytes>) {}
    fn confirm(&self, _: Vec<Bytes>) {}
    fn compact(&self, _: Version) {}
}

#[derive(Default)]
struct Ledger {
    acknowledged: Cell<u64>,
    uncertain: Cell<u64>,
    latest: Cell<Version>,
}

async fn counted(transaction: &Rc<dyn ConfigTransaction>) -> Result<u64, Fault> {
    let found = transaction.clone().value(COUNTER).await?;
    let text = found.unwrap_or(Bytes::from_static(b"0"));
    let text = std::str::from_utf8(&text).expect("a counter is text");
    Ok(text.parse().expect("a counter is a number"))
}

async fn increment(transaction: &Rc<dyn ConfigTransaction>, town: &Town) -> Result<(), Fault> {
    let count = counted(transaction).await?;
    town.wait_up_to(0.05).await?;
    transaction.set(&COUNTER, &Bytes::from((count + 1).to_string()))?;
    transaction.clone().commit().await
}

fn employ(town: &Town, ledger: &Rc<Ledger>, transaction: Rc<dyn ConfigTransaction>) {
    let (town, ledger) = (town.clone(), ledger.clone());
    TaskId::detach(Box::pin(async move {
        while town.now() < UNREST {
            match increment(&transaction, &town).await {
                Ok(()) => {
                    let version = transaction.committed_version();
                    let version = version.expect("a committed transaction has a version");
                    assert!(version > Version(0));
                    ledger.latest.set(ledger.latest.get().max(version));
                    ledger.acknowledged.set(ledger.acknowledged.get() + 1);
                    transaction.reset();
                    assert_eq!(transaction.committed_version(), None);
                    assert_eq!(transaction.size(), 0);
                }
                Err(fault) => {
                    let doubt = u64::from(fault.code == ErrorCode::COMMIT_UNKNOWN_RESULT);
                    ledger.uncertain.set(ledger.uncertain.get() + doubt);
                    let recovered = transaction.clone().recover(fault).await;
                    assert_eq!(
                        recovered.is_err(),
                        !matches!(
                            fault.code,
                            ErrorCode::NOT_COMMITTED | ErrorCode::TRANSACTION_TOO_OLD
                        )
                    );
                    transaction.reset();
                }
            }
            town.wait_up_to(2.0).await.expect("time passes");
        }
    }));
}

fn final_count(town: &Town, transaction: Rc<dyn ConfigTransaction>) -> (u64, Version) {
    let answer = Rc::new(Cell::new(None));
    let keeping = answer.clone();
    TaskId::detach(Box::pin(async move {
        let count = counted(&transaction).await.expect("a calm council answers");
        let version = transaction.cached_read_version();
        keeping.set(Some((count, version.expect("the version is known"))));
    }));
    town.live_until(town.now() + 60.0);
    answer.get().expect("a calm council answers in time")
}

#[test]
fn every_acknowledged_increment_is_kept_by_an_unruly_council() {
    let total = AtomicUsize::new(0);
    for_each_seed(1..=60, |seed| {
        let town = Town::founded(seed, Mood::Mischievous);
        let council = Council::seated(&town, [3, 5][seed as usize % 2]);
        let pace = Pace {
            polling: 0.5,
            compaction: Some(5.0),
        };
        let consumer =
            PaxosConsumer::new(council.clone(), Nobody, pace, Origin::CurrentCoordinators);
        let consuming = TaskId::detach(Box::pin(async move {
            consumer.consume().await.expect("a consumer keeps going");
        }));
        let returning = council.clone();
        council.disturb(UNREST, move |member| returning.admit(member));
        let ledger = Rc::new(Ledger::default());
        (0..3).for_each(|_| {
            employ(
                &town,
                &ledger,
                QuorumTransaction::new(Registry::of(&council)),
            );
        });
        town.live_until(UNREST + 60.0);
        let (count, version) = final_count(&town, QuorumTransaction::new(Registry::of(&council)));
        let (acknowledged, uncertain) = (ledger.acknowledged.get(), ledger.uncertain.get());
        assert!(
            (acknowledged..=acknowledged + uncertain).contains(&count),
            "seed {seed}: {count} increments, {acknowledged} acknowledged, {uncertain} uncertain"
        );
        assert!(version >= ledger.latest.get(), "seed {seed}");
        total.fetch_add(acknowledged as usize, Ordering::Relaxed);
        consuming.cancel();
    });
    let total = total.into_inner();
    assert!(total > 1000, "only {total} increments");
}

#[test]
fn a_single_node_counts_exactly() {
    let town = Town::founded(5, Mood::Calm);
    let council = Council::seated(&town, 1);
    let ledger = Rc::new(Ledger::default());
    let single = || SingleTransaction::new(Lexicon(town.clone()), Chamber::of(&council));
    (0..3).for_each(|_| employ(&town, &ledger, single()));
    town.live_until(UNREST + 60.0);
    let (count, version) = final_count(&town, single());
    assert_eq!(count, ledger.acknowledged.get() + ledger.uncertain.get());
    assert_eq!(version, ledger.latest.get());
    assert!(count > 100, "only {count} increments");
}

#[derive(Clone)]
struct Script {
    town: Town,
    openings: Vec<Result<Generation, Fault>>,
    votes: Vec<Result<(), Fault>>,
    residence: Residence,
}

impl Readers for Script {
    fn value(&self, _: Generation, _: &ConfigKey) -> Operation<Option<Setting>> {
        Box::pin(ready(Ok(None)))
    }

    fn names(&self, _: Generation, _: &Catalogue) -> Operation<Vec<Bytes>> {
        Box::pin(ready(Ok(Vec::new())))
    }
}

impl Script {
    fn later<T: Clone + 'static>(&self, node: usize, outcome: &Result<T, Fault>) -> Operation<T> {
        let (travel, outcome) = (self.town.wait(0.1 * (node + 1) as f64), outcome.clone());
        Box::pin(async move {
            travel.await?;
            outcome
        })
    }
}

impl Nodes for Script {
    type Readers = Self;

    fn count(&self) -> usize {
        self.openings.len()
    }

    fn residence(&self) -> Residence {
        self.residence
    }

    fn open(&self, node: usize, _: Option<Version>) -> Operation<Generation> {
        self.later(node, &self.openings[node])
    }

    fn commit(&self, node: usize, _: &Proposal) -> Operation<()> {
        self.later(node, &self.votes[node])
    }

    fn gather(&self, _: &[usize], _: Errand) -> Operation<Self> {
        Box::pin(ready(Ok(self.clone())))
    }
}

struct Stage {
    lexicon: Lexicon,
    script: Script,
}

impl Dictionary for Stage {
    type Host = Town;

    fn host(&self) -> &Town {
        self.lexicon.host()
    }

    fn patience(&self) -> Patience {
        self.lexicon.patience()
    }

    fn key(&self, name: &Bytes) -> Result<ConfigKey, Fault> {
        self.lexicon.key(name)
    }

    fn setting(&self, name: &Bytes, value: &Bytes) -> Result<Amendment, Fault> {
        self.lexicon.setting(name, value)
    }

    fn clearing(&self, name: &Bytes) -> Result<Amendment, Fault> {
        self.lexicon.clearing(name)
    }
}

impl Directory for Stage {
    type Nodes = Script;

    fn nodes(&self) -> Script {
        self.script.clone()
    }
}

type Performed = (Rc<QuorumTransaction<Stage>>, Option<Result<(), Fault>>);

fn performed(town: &Town, script: Script) -> Performed {
    let transaction = QuorumTransaction::new(Stage {
        lexicon: Lexicon(town.clone()),
        script,
    });
    let outcome = Rc::new(Cell::new(None));
    let (keeping, committing) = (outcome.clone(), transaction.clone().commit());
    TaskId::detach(Box::pin(async move {
        keeping.set(Some(committing.await));
    }));
    town.live_until(town.now() + 5.0);
    (transaction, outcome.get())
}

fn expected(votes: &[Result<(), Fault>]) -> Result<(), Fault> {
    let quorum = votes.len() / 2 + 1;
    let in_favour = votes.iter().filter(|vote| vote.is_ok()).count();
    match in_favour >= quorum {
        true => Ok(()),
        false => Err(UNCERTAIN),
    }
}

#[test]
fn only_a_majority_of_votes_commits() {
    let answers = [
        Ok(()),
        Err(CONFLICT),
        Err(TIMED_OUT),
        Err(BROKEN),
        Err(MOVED),
    ];
    (1..=4u32).for_each(|members| {
        let ballots = answers.len().pow(members);
        (0..ballots).for_each(|ballot| {
            let votes: Vec<Result<(), Fault>> = (0..members)
                .map(|member| answers[ballot / answers.len().pow(member) % answers.len()])
                .collect();
            let town = Town::founded(1, Mood::Calm);
            let agreed = Generation {
                committed: Version(3),
                live: Version(8),
            };
            let script = Script {
                town: town.clone(),
                openings: vec![Ok(agreed); members as usize],
                votes: votes.clone(),
                residence: Residence::Current,
            };
            let (transaction, outcome) = performed(&town, script);
            let expected = expected(&votes);
            assert_eq!(outcome, Some(expected), "{votes:?}");
            assert_eq!(transaction.cached_read_version(), Some(Version(3)));
            assert_eq!(
                transaction.committed_version(),
                expected.ok().map(|()| Version(8)),
                "{votes:?}"
            );
        });
    });
}

#[test]
fn a_divided_council_is_asked_again() {
    let town = Town::founded(2, Mood::Calm);
    let opened = |live| {
        Ok(Generation {
            committed: Version(3),
            live: Version(live),
        })
    };
    let script = |openings: [Result<Generation, Fault>; 3], residence| Script {
        town: town.clone(),
        openings: openings.to_vec(),
        votes: vec![Ok(()); 3],
        residence,
    };
    let divided = [opened(4), opened(5), opened(6)];
    let (_, outcome) = performed(&town, script(divided, Residence::Current));
    assert_eq!(outcome, None);
    let silent = [opened(4), Err(TIMED_OUT), Err(TIMED_OUT)];
    let (_, outcome) = performed(&town, script(silent, Residence::Current));
    assert_eq!(outcome, None);
    let broken = [opened(4), opened(4), Err(CONFLICT)];
    let (_, outcome) = performed(&town, script(broken, Residence::Current));
    assert_eq!(outcome, Some(Ok(())));
    let refused = [opened(4), Err(CONFLICT), opened(4)];
    let (transaction, outcome) = performed(&town, script(refused, Residence::Current));
    assert_eq!(outcome, Some(Err(CONFLICT)));
    assert_eq!(transaction.cached_read_version(), None);
}

#[test]
fn resetting_breaks_a_commit_that_is_under_way() {
    let town = Town::founded(3, Mood::Calm);
    let script = Script {
        town: town.clone(),
        openings: vec![Ok(Generation::at(Version(1))); 3],
        votes: vec![Ok(()); 3],
        residence: Residence::Current,
    };
    let transaction = QuorumTransaction::new(Stage {
        lexicon: Lexicon(town.clone()),
        script,
    });
    let outcome = Rc::new(Cell::new(None));
    let (keeping, committing) = (outcome.clone(), transaction.clone().commit());
    TaskId::detach(Box::pin(async move {
        keeping.set(Some(committing.await));
    }));
    town.live_until(0.25);
    transaction.reset();
    town.live_until(0.3);
    assert_eq!(outcome.get(), Some(Err(BROKEN)));
}

#[test]
fn only_the_three_listings_can_be_read() {
    let listed = |begin: &'static [u8], end: &'static [u8]| {
        Catalogue::listed_in(&Bytes::from_static(begin), &Bytes::from_static(end))
            .map_err(|fault| fault.code)
    };
    let classes = listed(b"\xff\xff/configClasses/", b"\xff\xff/configClasses0");
    assert_eq!(classes, Ok(Catalogue::Classes));
    let global = listed(b"\xff\xff/globalKnobs", b"\xff\xff/globalKnobs\0");
    assert_eq!(global, Ok(Catalogue::GlobalKnobs));
    let rack = listed(b"\xff\xff/knobs/rack", b"\xff\xff/knobs/rack\0");
    assert_eq!(rack, Ok(Catalogue::KnobsOf(Bytes::from_static(b"rack"))));
    let refused = Err(ErrorCode::INVALID_CONFIG_DB_RANGE_READ);
    assert_eq!(listed(b"\xff\xff/knobs/", b"\xff\xff/knobs0"), refused);
    assert_eq!(listed(b"a", b"a\0"), refused);
    assert_eq!(listed(b"", b"\xff"), refused);
}
