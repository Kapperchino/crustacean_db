mod post;

use std::{
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_configuration::{
    archive::{Enrolment, Place, Section},
    enrolment::{BroadcastRequest, Readiness, Registration},
    follower::{Contents, FollowerRequest, Quorum, Rollforward, Snapshot, Standing, Wanted},
    generation::Generation,
    key::ConfigKey,
    mutation::{Change, Changes, Knob, Mutation, Versioned},
    span::Moment,
    transactions::{ClassListing, Lookup, Opening, Session, TransactionRequest},
};
use crustacean_coordination::ask::{Ask, Reply};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::{Reporter, Value},
    fault::Fault,
    host::Host,
    promise::Promised,
    tasks::TaskId,
};
use post::{
    COORDINATORS, Premises, Service, annotation, mutation, some_key, some_mutation,
    town::{Mood, Town, UNWRITABLE, for_each_seed},
};

const PATIENCE: f64 = 30.0;

fn settled<A: Clone + 'static>(town: &Town, answer: Promised<A>) -> Result<A, ErrorCode> {
    while answer.outcome().is_none() {
        let before = town.now();
        town.live_until(before + 0.01);
        assert!(before < 1e6, "an answer never comes");
    }
    answer
        .outcome()
        .expect("the answer is there")
        .map_err(|fault: Fault| fault.code)
}

fn moment(version: i64) -> Moment {
    Moment::new(Version(version)).expect("the version is not negative")
}

#[test]
fn a_mutation_key_tells_its_version() {
    let town = Town::founded(1, Mood::Calm);
    (0..1000)
        .flat_map(|version| (0..5).map(move |index| (Version(version), index)))
        .for_each(|(version, index)| {
            let key = Place {
                moment: moment(version.0),
                index,
            }
            .key();
            assert_eq!(Section::MUTATIONS.version_of(&key, &town), Ok(version));
        });
}

#[test]
fn mutation_keys_sort_by_version_and_place() {
    let early = (0..1000).flat_map(|version| (0..5).map(move |index| (version, index)));
    let late = (0..1000).map(|index| (1000, index));
    let keys: Vec<Bytes> = early
        .chain(late)
        .map(|(version, index)| Place {
            moment: moment(version),
            index,
        })
        .map(Place::key)
        .collect();
    assert!(keys.is_sorted());
}

#[derive(Default)]
struct Model {
    generation: Generation,
    compacted: Version,
    base: BTreeMap<ConfigKey, Knob>,
    history: Vec<Versioned<Mutation>>,
}

fn replayed<'a>(
    base: &BTreeMap<ConfigKey, Knob>,
    mutations: impl IntoIterator<Item = &'a Versioned<Mutation>>,
) -> BTreeMap<ConfigKey, Knob> {
    mutations
        .into_iter()
        .fold(base.clone(), |mut knobs, mutation| {
            let Mutation { key, change, .. } = &mutation.content;
            match change {
                Change::Set(knob) => knobs.insert(key.clone(), knob.clone()),
                Change::Clear => knobs.remove(key),
            };
            knobs
        })
}

impl Model {
    fn knobs(&self) -> BTreeMap<ConfigKey, Knob> {
        replayed(&self.base, &self.history)
    }

    fn between(&self, after: Version, until: Version) -> Vec<Versioned<Mutation>> {
        self.history
            .iter()
            .filter(|mutation| after < mutation.version && mutation.version <= until)
            .cloned()
            .collect()
    }

    fn extend(&mut self, version: Version, mutations: &[Mutation]) {
        self.history.extend(
            mutations
                .iter()
                .cloned()
                .map(|content| Versioned { version, content }),
        );
    }

    fn compact(&mut self, target: Version) {
        let folded = self.between(self.compacted, target);
        self.base = replayed(&self.base, &folded);
        self.history.retain(|mutation| mutation.version > target);
        self.compacted = folded.last().map_or(self.compacted, |last| last.version);
    }

    fn some_version(&self, town: &Town) -> Version {
        let span = self.generation.committed.0 - self.compacted.0;
        Version(self.compacted.0 + town.below(span as u64 + 1) as i64)
    }
}

struct Comparison {
    town: Town,
    premises: Premises,
    model: Model,
}

impl Comparison {
    fn started(seed: u64) -> Self {
        let town = Town::founded(seed, Mood::Mischievous);
        let premises = Premises::opened(&town, Service::Enrolled);
        let comparison = Self {
            model: Model::default(),
            premises,
            town,
        };
        let lock = comparison
            .premises
            .follow(COORDINATORS + 1, FollowerRequest::Lock);
        assert_eq!(comparison.answer(lock), Ok(()));
        let readiness = Readiness {
            coordinators: COORDINATORS,
            snapshot: Snapshot::default(),
            version: Version(-1),
            live: Version(-1),
        };
        let ready = comparison
            .premises
            .broadcast(readiness, BroadcastRequest::Ready);
        assert_eq!(comparison.answer(ready), Ok(()));
        comparison
    }

    fn answer<A: Clone + 'static>(&self, answer: Promised<A>) -> Result<A, ErrorCode> {
        settled(&self.town, answer)
    }

    fn session(&self) -> Session {
        Session {
            coordinators: COORDINATORS,
            generation: self.model.generation,
        }
    }

    fn mutations(&self) -> Vec<Mutation> {
        (0..=self.town.below(4))
            .map(|_| some_mutation(&self.town))
            .collect()
    }

    fn begin(&mut self) {
        let hint = self.town.one_in(3).then(|| {
            let ahead = self.town.below(5) as i64 - 2;
            Version((self.model.generation.live.0 + ahead).max(0))
        });
        let opened = self.answer(self.premises.begin(COORDINATORS, hint));
        let live = hint
            .map_or(0, |hint| hint.0 + 1)
            .max(self.model.generation.live.0 + 1);
        self.model.generation.live = Version(live);
        assert_eq!(opened, Ok(self.model.generation));
    }

    fn commit(&mut self) {
        self.begin();
        let mutations = self.mutations();
        let version = self.model.generation.live;
        let committed = self.premises.commit(self.session(), mutations.clone());
        assert_eq!(self.answer(committed), Ok(()));
        self.model.extend(version, &mutations);
        self.model.generation = Generation::at(version);
    }

    fn conflict(&mut self) {
        self.begin();
        let overtaken = self.session();
        self.begin();
        let refused = self.premises.commit(overtaken, self.mutations());
        assert_eq!(self.answer(refused), Err(ErrorCode::NOT_COMMITTED));
        self.commit();
        let refused = self.premises.commit(overtaken, self.mutations());
        assert_eq!(self.answer(refused), Err(ErrorCode::COMMIT_UNKNOWN_RESULT));
        let read = self
            .premises
            .transact(overtaken, TransactionRequest::Classes);
        assert_eq!(self.answer(read), Err(ErrorCode::TRANSACTION_TOO_OLD));
    }

    fn misdirect(&mut self) {
        let stranger = Session {
            coordinators: COORDINATORS + 1,
            ..self.session()
        };
        let refused = self.premises.commit(stranger, self.mutations());
        assert_eq!(self.answer(refused), Err(ErrorCode::COORDINATORS_CHANGED));
        let refused = self.premises.begin(COORDINATORS + 1, None);
        assert_eq!(self.answer(refused), Err(ErrorCode::COORDINATORS_CHANGED));
    }

    fn compact(&mut self) {
        let target = self.model.some_version(&self.town);
        assert_eq!(self.answer(self.premises.compact(target)), Ok(()));
        self.model.compact(target);
    }

    fn roll_forward(&mut self) {
        let rollback = self
            .town
            .one_in(2)
            .then(|| self.model.some_version(&self.town));
        let known = self.model.generation.committed;
        let kept = rollback.unwrap_or(known);
        let target = Version(known.0 + 1 + self.town.below(4) as i64);
        let mutations: Vec<Versioned<Mutation>> = (kept.0 + 1..=target.0)
            .flat_map(|version| {
                self.mutations().into_iter().map(move |content| Versioned {
                    version: Version(version),
                    content,
                })
            })
            .collect();
        let request = Rollforward {
            rollback,
            known,
            target,
            changes: Changes {
                annotations: vec![Versioned {
                    version: target,
                    content: annotation(&self.town),
                }],
                mutations: mutations.clone(),
            },
            quorum: Quorum::Usual,
        };
        let stale = Rollforward {
            known: target,
            ..request.clone()
        };
        let refused = self.premises.follow(stale, FollowerRequest::Rollforward);
        assert_eq!(self.answer(refused), Err(ErrorCode::TRANSACTION_TOO_OLD));
        let rolled = self.premises.follow(request, FollowerRequest::Rollforward);
        assert_eq!(self.answer(rolled), Ok(()));
        self.model
            .history
            .retain(|mutation| mutation.version <= kept);
        self.model.history.extend(mutations);
        self.model.generation = Generation::at(target);
    }

    fn fetch(&self) {
        let committed = self.model.generation.committed;
        let some = |spread: i64| {
            let offset = self.town.below(spread as u64 * 2 + 1) as i64 - spread;
            Version((committed.0 + offset).max(0))
        };
        let (one, other) = (some(6), some(2));
        let (seen, until) = (one.min(other), one.max(other));
        let answer = self
            .premises
            .follow(Wanted { seen, until }, FollowerRequest::Changes);
        let expected = match (seen < self.model.compacted, until > committed) {
            (true, _) => Err(ErrorCode::VERSION_ALREADY_COMPACTED),
            (false, true) => Err(ErrorCode::PROCESS_BEHIND),
            (false, false) => Ok(self.model.between(seen, until)),
        };
        let mutations = self.answer(answer).map(|changes| changes.mutations);
        assert_eq!(mutations, expected);
    }

    fn restart(&self) {
        self.premises.close();
        self.premises.open();
    }

    fn check(&self) {
        let committed = self.model.generation.committed;
        let knobs = self.model.knobs();
        let standing = self
            .answer(self.premises.follow((), FollowerRequest::Standing))
            .expect("a node knows its standing");
        assert_eq!(
            standing,
            Standing {
                enrolment: Enrolment::Registered,
                compacted: self.model.compacted,
                generation: self.model.generation,
            }
        );
        let Contents {
            version,
            snapshot,
            changes,
        } = self
            .answer(self.premises.follow(committed.0, FollowerRequest::Contents))
            .expect("a node hands out its contents");
        assert_eq!(version, self.model.compacted);
        assert_eq!(snapshot.0, self.model.base);
        assert_eq!(replayed(&snapshot.0, &changes.mutations), knobs);
        let key = some_key(&self.town);
        let session = self.session();
        let class = key.class.clone();
        let found = self.premises.transact(
            Lookup {
                session,
                key: key.clone(),
            },
            TransactionRequest::Get,
        );
        assert_eq!(self.answer(found), Ok(knobs.get(&key).cloned()));
        let listed = self.premises.transact(
            ClassListing {
                session,
                class: class.clone(),
            },
            TransactionRequest::Knobs,
        );
        let expected: Vec<Bytes> = knobs
            .keys()
            .filter(|key| key.class == class)
            .map(|key| key.knob.clone())
            .collect();
        assert_eq!(self.answer(listed), Ok(expected));
        let classes = self.premises.transact(session, TransactionRequest::Classes);
        let known: BTreeSet<Bytes> = self
            .answer(classes)
            .expect("a node lists its classes")
            .into_iter()
            .collect();
        assert!(
            knobs
                .keys()
                .filter_map(|key| key.class.as_ref())
                .all(|class| known.contains(class))
        );
    }

    fn step(&mut self) {
        match self.town.below(9) {
            0..=2 => self.commit(),
            3 => self.conflict(),
            4 => self.misdirect(),
            5 => self.compact(),
            6 => self.roll_forward(),
            7 => self.fetch(),
            _ => self.restart(),
        }
    }
}

#[test]
fn a_node_behaves_like_a_plain_history() {
    for_each_seed(1..=150, |seed| {
        let mut comparison = Comparison::started(seed);
        (0..60).for_each(|_| {
            comparison.step();
            comparison.check();
        });
    });
}

#[test]
fn a_locked_node_refuses_transactions_until_new_coordinators_admit_it() {
    let mut comparison = Comparison::started(5);
    comparison.commit();
    let knobs = comparison.model.knobs();
    let stranger = comparison
        .premises
        .follow(COORDINATORS + 9, FollowerRequest::Lock);
    assert_eq!(comparison.answer(stranger), Ok(()));
    comparison.commit();
    let locked = comparison
        .premises
        .follow(COORDINATORS, FollowerRequest::Lock);
    assert_eq!(comparison.answer(locked), Ok(()));
    comparison.restart();
    let refused = comparison
        .premises
        .commit(comparison.session(), comparison.mutations());
    assert_eq!(
        comparison.answer(refused),
        Err(ErrorCode::COORDINATORS_CHANGED)
    );
    let ready = |coordinators, version| Readiness {
        coordinators,
        snapshot: Snapshot(knobs.clone()),
        version: Version(version),
        live: Version(version + 3),
    };
    let same = comparison
        .premises
        .broadcast(ready(COORDINATORS, 40), BroadcastRequest::Ready);
    assert_eq!(comparison.answer(same), Ok(()));
    let seen = |comparison: &Comparison| {
        let registered = comparison
            .premises
            .broadcast((), BroadcastRequest::Registered);
        comparison.answer(registered)
    };
    let before = comparison.model.generation.committed;
    let registration = |seen| Registration {
        enrolment: Enrolment::Registered,
        seen,
    };
    assert_eq!(seen(&comparison), Ok(registration(before)));
    let new = comparison
        .premises
        .broadcast(ready(COORDINATORS + 1, 50), BroadcastRequest::Ready);
    assert_eq!(comparison.answer(new), Ok(()));
    assert_eq!(seen(&comparison), Ok(registration(Version(50))));
    let contents = comparison.premises.follow(50, FollowerRequest::Contents);
    let contents = comparison
        .answer(contents)
        .expect("a node hands out its contents");
    assert_eq!(contents.snapshot, Snapshot(knobs));
    assert_eq!(contents.changes, Changes::default());
}

#[test]
fn a_fresh_node_serves_transactions_only_after_it_is_admitted() {
    let town = Town::founded(3, Mood::Calm);
    let premises = Premises::opened(&town, Service::Whole);
    let early = premises.begin(COORDINATORS, None);
    let standing = premises.follow((), FollowerRequest::Standing);
    town.live_until(PATIENCE);
    assert!(early.outcome().is_none());
    assert_eq!(
        settled(&town, standing).map(|standing| standing.enrolment),
        Ok(Enrolment::Unregistered)
    );
    let ready = Readiness {
        coordinators: COORDINATORS,
        snapshot: Snapshot::default(),
        version: Version(-1),
        live: Version(-1),
    };
    let admitted = premises.broadcast(ready, BroadcastRequest::Ready);
    assert_eq!(settled(&town, admitted), Ok(()));
    let opened = settled(&town, early).expect("the node is admitted");
    assert_eq!(opened.live, Version(1));
}

#[test]
fn a_node_that_ends_while_it_answers_leaves_its_store_and_other_requests_alone() {
    let town = Town::founded(3, Mood::Calm);
    let premises = Premises::opened(&town, Service::Enrolled);
    let site = premises.clone();
    let opening = Opening {
        coordinators: 0,
        seen: None,
    };
    let last = premises.knock(opening, |doors, ask| {
        let Ask { question, reply } = ask;
        let reply = Reply::new(move |answer: Result<Generation, Fault>| {
            site.demolish();
            reply.answer(answer.expect("a node opens a transaction"));
        });
        let request = TransactionRequest::Open(Ask { question, reply });
        doors
            .transactions
            .unbounded_send(request)
            .expect("the node listens");
    });
    let late = premises.begin(0, None);
    assert!(settled(&town, last).is_ok());
    assert_eq!(settled(&town, late), Err(ErrorCode::BROKEN_PROMISE));
}

#[test]
fn concurrent_transactions_on_one_node_are_serial() {
    for_each_seed(1..=100, |seed| {
        const CLIENTS: u64 = 4;
        const INCREMENTS: u64 = 5;
        let town = Town::founded(seed, Mood::Mischievous);
        let premises = Premises::opened(&town, Service::Whole);
        let ready = Readiness {
            coordinators: COORDINATORS,
            snapshot: Snapshot::default(),
            version: Version(-1),
            live: Version(-1),
        };
        let admitted = premises.broadcast(ready, BroadcastRequest::Ready);
        assert_eq!(settled(&town, admitted), Ok(()));
        let key = ConfigKey {
            class: None,
            knob: Bytes::from_static(b"counter"),
        };
        let done = Rc::new(std::cell::Cell::new(0));
        (0..CLIENTS).for_each(|_| {
            let (town, premises, key, done) =
                (town.clone(), premises.clone(), key.clone(), done.clone());
            TaskId::detach(Box::pin(async move {
                let mut remaining = INCREMENTS;
                while remaining > 0 {
                    town.wait_up_to(4.0).await.expect("time passes");
                    let outcome = increment(&town, &premises, &key).await;
                    remaining -= u64::from(outcome.is_ok());
                }
                done.set(done.get() + 1);
            }));
        });
        town.live_until(town.now() + 500.0);
        assert_eq!(done.get(), CLIENTS);
        let contents = settled(
            &town,
            premises.follow(
                settled(&town, premises.follow((), FollowerRequest::Standing))
                    .expect("a node knows its standing")
                    .generation
                    .committed
                    .0,
                FollowerRequest::Contents,
            ),
        )
        .expect("a node hands out its contents");
        let knobs = replayed(&contents.snapshot.0, &contents.changes.mutations);
        assert_eq!(
            knobs.get(&key).map(|knob| knob.text.clone()),
            Some(Bytes::from((CLIENTS * INCREMENTS).to_string()))
        );
    });
}

async fn increment(town: &Town, premises: &Premises, key: &ConfigKey) -> Result<(), Fault> {
    let generation = premises.begin(COORDINATORS, None).await?;
    town.wait_up_to(0.05).await?;
    let session = Session {
        coordinators: COORDINATORS,
        generation,
    };
    let lookup = Lookup {
        session,
        key: key.clone(),
    };
    let count = premises
        .transact(lookup, TransactionRequest::Get)
        .await?
        .map_or(0, |knob| {
            String::from_utf8_lossy(&knob.text)
                .parse::<u64>()
                .expect("the counter is a number")
        });
    town.wait_up_to(0.05).await?;
    let change = Change::Set(post::knob((count + 1).to_string()));
    premises
        .commit(session, vec![mutation(key.clone(), change)])
        .await
}

struct Doomed {
    town: Town,
    premises: Premises,
    session: Session,
    durable: BTreeMap<Bytes, Bytes>,
}

impl Doomed {
    fn after_two_commits() -> Self {
        let town = Town::founded(9, Mood::Calm);
        let premises = Premises::opened(&town, Service::Doomed);
        let session = [1, 2].map(|_| {
            let generation = settled(&town, premises.begin(0, None)).expect("a node opens");
            let session = Session {
                coordinators: 0,
                generation,
            };
            let committed = premises.commit(session, vec![some_mutation(&town)]);
            assert_eq!(settled(&town, committed), Ok(()));
            Session {
                generation: Generation::at(generation.live),
                ..session
            }
        })[1];
        let standing = premises.follow((), FollowerRequest::Standing);
        assert!(settled(&town, standing).is_ok());
        Self {
            durable: premises.cabinet.durable(),
            session,
            premises,
            town,
        }
    }

    fn ends_with<A: Clone + 'static>(self, answer: Promised<A>, fault: Fault) {
        let refused = settled(&self.town, answer).map(drop);
        assert_eq!(refused, Err(ErrorCode::BROKEN_PROMISE));
        assert_eq!(*self.premises.failures.borrow(), [fault]);
        self.town.live_until(self.town.now() + PATIENCE);
        assert_eq!(self.premises.cabinet.durable(), self.durable);
    }

    fn rollforward(&self, rollback: Option<i64>, versions: &[i64], annotated: i64) -> Rollforward {
        let known = self.session.generation.committed;
        Rollforward {
            rollback: rollback.map(Version),
            known,
            target: Version(known.0 + 5),
            changes: Changes {
                mutations: versions
                    .iter()
                    .map(|version| Versioned {
                        version: Version(*version),
                        content: some_mutation(&self.town),
                    })
                    .collect(),
                annotations: vec![Versioned {
                    version: Version(annotated),
                    content: annotation(&self.town),
                }],
            },
            quorum: Quorum::Usual,
        }
    }

    fn ends_after(self, request: Rollforward) {
        let answer = self.premises.follow(request, FollowerRequest::Rollforward);
        self.ends_with(answer, Fault::INTERNAL);
    }
}

#[test]
fn a_rollback_before_the_first_version_ends_only_the_node() {
    [-2, -3, i64::MIN].into_iter().for_each(|rollback| {
        let doomed = Doomed::after_two_commits();
        let request = doomed.rollforward(Some(rollback), &[3], 3);
        doomed.ends_after(request);
    });
}

#[test]
fn a_rollback_of_everything_is_allowed() {
    let node = Doomed::after_two_commits();
    let request = node.rollforward(Some(-1), &[0, 0, 3], 3);
    let answer = node.premises.follow(request, FollowerRequest::Rollforward);
    assert_eq!(settled(&node.town, answer), Ok(()));
    let contents = node.premises.follow(7, FollowerRequest::Contents);
    let contents = settled(&node.town, contents).expect("a node hands out its contents");
    let versions: Vec<Version> = contents
        .changes
        .mutations
        .iter()
        .map(|mutation| mutation.version)
        .collect();
    assert_eq!(versions, [0, 0, 3].map(Version));
}

#[test]
fn disordered_or_negative_changes_are_never_recorded() {
    [
        (vec![5, 3, 5], 5),
        (vec![4, 3], 4),
        (vec![3, 5, -1], 5),
        (vec![3, 4], -1),
        (vec![3, 4], i64::MIN),
    ]
    .into_iter()
    .for_each(|(versions, annotated)| {
        let doomed = Doomed::after_two_commits();
        let request = doomed.rollforward(None, &versions, annotated);
        doomed.ends_after(request);
    });
}

#[test]
fn versions_without_a_successor_are_refused() {
    let doomed = Doomed::after_two_commits();
    let answer = doomed.premises.begin(0, Some(Version(i64::MAX)));
    doomed.ends_with(answer, Fault::INTERNAL);
    let doomed = Doomed::after_two_commits();
    let answer = doomed.premises.compact(Version(i64::MAX));
    doomed.ends_with(answer, Fault::INTERNAL);
    let doomed = Doomed::after_two_commits();
    let wanted = Wanted {
        seen: Version(i64::MAX),
        until: Version(0),
    };
    let answer = doomed.premises.follow(wanted, FollowerRequest::Changes);
    doomed.ends_with(answer, Fault::INTERNAL);
}

#[test]
fn an_unwritable_store_ends_only_the_node() {
    let doomed = Doomed::after_two_commits();
    doomed.premises.cabinet.seal();
    let answer = doomed.premises.begin(0, None);
    doomed.ends_with(answer, UNWRITABLE);
    let doomed = Doomed::after_two_commits();
    doomed.premises.cabinet.seal();
    let answer = doomed.premises.compact(Version(2));
    doomed.ends_with(answer, UNWRITABLE);
}

#[test]
fn an_inverted_request_is_reported_and_ends_only_the_node() {
    let doomed = Doomed::after_two_commits();
    doomed.town.foresee(c"InvertedRange");
    let wanted = Wanted {
        seen: Version(2),
        until: Version(0),
    };
    let answer = doomed.premises.follow(wanted, FollowerRequest::Changes);
    let town = doomed.town.clone();
    doomed.ends_with(answer, Fault::genuine(ErrorCode::INVERTED_RANGE));
    let told: Vec<(Reporter, Vec<Value>)> = town
        .take_troubles()
        .into_iter()
        .map(|event| {
            (
                event.reporter,
                event
                    .details
                    .into_iter()
                    .map(|detail| detail.value)
                    .collect(),
            )
        })
        .collect();
    let bounds = [3, 1].map(|version| Value::from(Place::first(moment(version)).key()));
    assert_eq!(told, [(Reporter::Nobody, bounds.to_vec())]);
}
