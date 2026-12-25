mod bench;

use std::{collections::BTreeMap, rc::Rc};

use bench::{ENTRY_BYTES, ID, Letter, Mailbox, Rig, Setup, finish, frame, packet};
use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log::{
    entry::Entry,
    generation::{Readiness, SpillType},
    keys::{Keys, Method},
    peek::{Patience, Peek, Reply, Request, Scope},
    pop::Pop,
    sessions::Handoff,
    spill::Spill,
    spilled::Spilled,
    station::Redirection,
    trim::Trim,
};
use crustacean_runtime::{fault::Fault, host::Setting};
use crustacean_storage::excerpt::Extent;
use futures::FutureExt;

const STEPS: usize = 300;

fn tag(locality: i8, id: u16) -> Tag {
    Tag {
        locality: Locality(locality),
        id,
    }
}

fn known_tags() -> Vec<Tag> {
    let storage = (0..3).map(|id| tag(0, id));
    let state = (0..2).map(|id| tag(Locality::TRANSACTION_STATE.0, id));
    let router = (0..2).map(|id| tag(Locality::LOG_ROUTER.0, id));
    storage.chain(state).chain(router).collect()
}

struct Dice(u32);

impl Dice {
    fn roll(&mut self, sides: usize) -> usize {
        self.0 = self.0.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        (self.0 >> 12) as usize % sides
    }
}

#[derive(Default)]
struct Expected {
    popped: Version,
    messages: Vec<(Version, Vec<u8>)>,
}

struct World {
    rig: Rig,
    dice: Dice,
    expected: BTreeMap<Tag, Expected>,
    latest: Version,
    places: BTreeMap<Version, Extent>,
}

impl World {
    fn new(seed: u32, spill_type: SpillType) -> Self {
        let rig = Rig::new(Setup {
            spill_type,
            reply_bytes: 500,
            ..Setup::default()
        });
        rig.era.marks.locality.set(Locality(0));
        rig.era.marks.readiness.set(Readiness::Initialized);
        Self {
            rig,
            dice: Dice(seed),
            expected: BTreeMap::new(),
            latest: Version(0),
            places: BTreeMap::new(),
        }
    }

    fn commit(&mut self) {
        self.latest = self.latest.next();
        let known = known_tags();
        let frames: Vec<Vec<u8>> = (0..self.dice.roll(5))
            .map(|_| {
                let tags: Vec<Tag> = known
                    .iter()
                    .filter(|_| self.dice.roll(3) == 0)
                    .copied()
                    .collect();
                let body = vec![self.dice.roll(256) as u8; self.dice.roll(120)];
                let framed = frame(&tags, &body);
                tags.iter().for_each(|tag| {
                    let expected = self.expected.entry(*tag).or_default();
                    if self.latest >= expected.popped {
                        expected.messages.push((self.latest, framed.clone()));
                    }
                });
                framed
            })
            .collect();
        let era = &self.rig.era;
        let entry = Entry {
            version: self.latest,
            messages: packet(&frames).bytes().clone(),
            known_committed: Version(0),
            id: ID,
        };
        let place = entry.append_to(self.rig.tape.as_ref());
        self.places.insert(self.latest, place);
        era.note_entry(self.latest, place);
        era.record(self.latest, &packet(&frames));
        era.version.set(self.latest);
        era.queue_committed.set(self.latest);
        era.shared.commits.set(self.latest);
    }

    fn pop(&mut self) {
        let known = known_tags();
        let tag = known[self.dice.roll(known.len())];
        let to = Version(self.dice.roll(self.latest.0 as usize + 3) as i64);
        finish(
            Pop {
                generation: self.rig.era.clone(),
                tag,
                to,
            }
            .request(),
        );
        let expected = self.expected.entry(tag).or_default();
        expected.popped = expected.popped.max(to);
        expected
            .messages
            .retain(|(version, _)| *version >= expected.popped);
    }

    fn spill(&mut self) {
        let done = self.rig.era.marks.spilled.get();
        let ahead = (self.latest.0 - done.0) as usize;
        if ahead > 0 {
            let until = Version(done.0 + 1 + self.dice.roll(ahead) as i64);
            finish(
                Spill {
                    generation: self.rig.era.clone(),
                    until,
                }
                .run(),
            );
            finish(Trim(self.rig.era.clone()).run());
        }
    }

    fn check(&mut self) {
        known_tags().into_iter().for_each(|tag| {
            self.check_peeks(tag);
            self.check_storage(tag);
        });
        self.check_queue();
    }

    fn peek(&self, tag: Tag, asked: Handoff) -> Reply {
        let mailbox = Rc::new(Mailbox::default());
        let request = Request {
            tag,
            asked,
            patience: Patience::Refuse,
            turn: None,
        };
        finish(
            Peek {
                generation: self.rig.era.clone(),
                request,
                caller: Box::new(Letter(mailbox.clone())),
            }
            .run(),
        );
        let reply = mailbox.0.borrow_mut().pop().expect("the peek replies");
        reply.expect("the peek succeeds")
    }

    fn check_peeks(&mut self, tag: Tag) {
        let popped = self.rig.era.popped(tag);
        let begin = popped.max(Version(self.dice.roll(self.latest.0 as usize + 2) as i64));
        let wanted = self
            .expected
            .get(&tag)
            .into_iter()
            .flat_map(|expected| &expected.messages)
            .filter(|(version, _)| *version >= begin)
            .fold(
                (Version::NONE, Vec::new()),
                |(last, mut bytes), (version, framed)| {
                    if *version != last {
                        bytes.extend_from_slice(&(-1i32).to_le_bytes());
                        bytes.extend_from_slice(&version.0.to_le_bytes());
                    }
                    bytes.extend_from_slice(framed);
                    (*version, bytes)
                },
            )
            .1;
        let mut found = Vec::new();
        let mut asked = Handoff {
            begin,
            scope: Scope::Everything,
        };
        while asked.begin <= self.latest {
            let reply = self.peek(tag, asked);
            let bytes: Vec<u8> = reply.messages.slices().flatten().copied().collect();
            assert_eq!(bytes.len(), reply.messages.length());
            match asked.scope {
                Scope::Everything => assert!(reply.end > asked.begin),
                Scope::SpilledOnly => {
                    assert!(reply.end >= asked.begin);
                    assert!(reply.end > asked.begin || reply.scope == Scope::Everything);
                }
            }
            assert_eq!(reply.popped, None);
            found.extend(bytes);
            asked = Handoff {
                begin: reply.end,
                scope: reply.scope,
            };
        }
        assert_eq!(found, wanted);
    }

    fn check_storage(&self, tag: Tag) {
        let era = &self.rig.era;
        let method = era.method(tag);
        let (popped, spilled) = (era.popped(tag), era.marks.spilled.get());
        let range = Keys(ID).spilled_before(method, tag, Version::LAST);
        let shelf = self.rig.shelf.0.borrow();
        let found: Vec<(Version, usize)> = shelf
            .range(range.begin().clone()..range.end().clone())
            .flat_map(|(key, value)| match method {
                Method::ByValue => {
                    let version = key.last_chunk().copied().expect("keys end in a version");
                    vec![(Version(i64::from_be_bytes(version)), value.len())]
                }
                Method::ByReference => Spilled::list(value)
                    .expect("batches decode")
                    .into_iter()
                    .inspect(|spilled| {
                        assert_eq!(spilled.extent(), self.places[&spilled.version]);
                    })
                    .map(|spilled| (spilled.version, spilled.message_bytes as usize))
                    .collect(),
            })
            .filter(|(version, _)| *version >= popped)
            .collect();
        let wanted = self
            .expected
            .get(&tag)
            .into_iter()
            .flat_map(|expected| &expected.messages)
            .filter(|(version, _)| *version <= spilled)
            .fold(BTreeMap::new(), |mut sizes, (version, framed)| {
                let prefix = match method {
                    Method::ByValue => 0,
                    Method::ByReference => 4,
                };
                *sizes.entry(*version).or_insert(0) += framed.len() - prefix;
                sizes
            });
        assert_eq!(found, wanted.into_iter().collect::<Vec<_>>());
    }

    fn check_queue(&self) {
        let era = &self.rig.era;
        let oldest_needed = self
            .expected
            .iter()
            .filter(|(tag, _)| era.method(**tag) == Method::ByReference)
            .filter_map(|(_, expected)| expected.messages.first())
            .map(|(version, _)| self.places[version].start)
            .min();
        if let (Some(needed), Some(popped)) = (oldest_needed, self.rig.tape.popped.borrow().last())
        {
            assert!(*popped <= needed, "popped {popped:?}, needed {needed:?}");
        }
    }

    fn drain(&mut self) {
        let (era, latest) = (self.rig.era.clone(), self.latest);
        if era.marks.spilled.get() < latest {
            finish(
                Spill {
                    generation: era.clone(),
                    until: latest,
                }
                .run(),
            );
        }
        assert_eq!(era.bytes.input.get(), era.bytes.durable.get());
        assert_eq!(era.shared.bytes.input.get(), era.shared.bytes.durable.get());
        assert_eq!(
            era.shared.overhead.input.get(),
            era.shared.overhead.durable.get()
        );
    }
}

fn explore(seed: u32, spill_type: SpillType) {
    let mut world = World::new(seed, spill_type);
    (0..STEPS).for_each(|_| {
        match world.dice.roll(8) {
            0 => world.spill(),
            1 | 2 => world.pop(),
            _ => world.commit(),
        }
        world.check();
    });
    world.drain();
}

#[test]
fn random_histories_match_the_model_when_spilling_by_reference() {
    (1..=8).for_each(|seed| explore(seed, SpillType::Reference));
}

#[test]
fn random_histories_match_the_model_when_spilling_by_value() {
    (1..=8).for_each(|seed| explore(seed, SpillType::Value));
}

#[test]
fn replies_end_after_the_version_that_fills_them() {
    let rig = Rig::new(Setup::default());
    let wanted = tag(0, 0);
    rig.era.marks.locality.set(Locality(0));
    (1..=5).for_each(|version| {
        let message = frame(&[wanted], &[0; 27]);
        assert_eq!(message.len(), 40);
        rig.era.record(Version(version), &packet(&[message]));
    });
    let gathered = rig.era.gather(wanted, Version(2), Version(100));
    assert_eq!(gathered.harvest.length(), 2 * (12 + 40));
    assert_eq!(gathered.end, Version(4));
    let rest = rig.era.gather(wanted, Version(4), Version(100));
    assert_eq!((rest.harvest.length(), rest.end), (2 * 52, Version(100)));
}

#[test]
fn popping_a_brand_new_log_does_not_complete_a_recovery_it_never_had() {
    let tags = vec![tag(0, 0), tag(0, 1)];
    let rig = Rig::new(Setup {
        tags: tags.clone(),
        ..Setup::default()
    });
    rig.era.start_tags();
    tags.into_iter().zip([-1, -2]).for_each(|(tag, remaining)| {
        finish(
            Pop {
                generation: rig.era.clone(),
                tag,
                to: Version(5),
            }
            .request(),
        );
        assert_eq!(rig.era.recovery.remaining(), remaining);
    });
    assert!(!rig.era.recovery.complete.is_settled());
}

#[test]
fn recovery_completes_once_every_tag_is_popped_past_it() {
    let tags = vec![tag(0, 0), tag(0, 1)];
    let rig = Rig::new(Setup {
        tags: tags.clone(),
        ..Setup::default()
    });
    let era = &rig.era;
    era.marks.recovered_at.set(Version(10));
    era.marks.durable_known_committed.set(Version(10));
    era.recovery
        .expect(&tags, &[Version(9), Version(6), Version(3)]);
    era.start_tags();
    let pop = |tag, to| {
        finish(
            Pop {
                generation: era.clone(),
                tag,
                to: Version(to),
            }
            .request(),
        );
    };
    assert_eq!(era.recovery.oldest_needed(), Some(Version(3)));
    pop(tags[0], 7);
    assert_eq!(era.recovery.oldest_needed(), Some(Version(3)));
    pop(tags[1], 11);
    assert_eq!(era.recovery.oldest_needed(), Some(Version(6)));
    assert!(!era.recovery.complete.is_settled());
    pop(tags[0], 11);
    assert_eq!(era.recovery.oldest_needed(), Some(Version(9)));
    assert!(era.recovery.complete.is_settled());
}

#[test]
fn each_accepted_tag_is_indexed_and_charged() {
    let rig = Rig::new(Setup::default());
    rig.era.marks.locality.set(Locality(0));
    let tags = [
        tag(0, 1),
        tag(1, 1),
        tag(Locality::LOG_ROUTER.0, 5),
        tag(Locality::TRANSACTION_STATE.0, 4),
    ];
    let message = frame(&tags, &[1; 20]);
    let charged = (message.len() as f64 * (16.0 / 15.0)) as i64;
    rig.era.record(Version(1), &packet(&[message]));
    let indexed = [
        tag(0, 1),
        tag(Locality::LOG_ROUTER.0, 1),
        tag(Locality::TRANSACTION_STATE.0, 0),
    ];
    let messages = &rig.era.messages;
    assert!(
        indexed
            .iter()
            .all(|tag| messages.tag(*tag).is_some_and(|log| !log.is_empty()))
    );
    assert_eq!(messages.tags().len(), indexed.len());
    assert_eq!(rig.era.bytes.input.get(), charged + 3 * ENTRY_BYTES);
    assert_eq!(rig.era.shared.overhead.input.get(), 3 * ENTRY_BYTES);
}

#[test]
fn postponed_pops_are_replayed_once_at_their_highest_version() {
    let rig = Rig::new(Setup::default());
    let era = &rig.era;
    let pop = |to| {
        finish(
            Pop {
                generation: era.clone(),
                tag: tag(0, 0),
                to: Version(to),
            }
            .request(),
        );
    };
    let popped = || era.messages.tag(tag(0, 0)).map(|log| log.popped.get());
    era.shared.pop_gate.close("snapshot".to_owned(), 5.0);
    [8, 12, 3].into_iter().for_each(pop);
    assert_eq!(rig.desk.adopted.get(), 1);
    assert_eq!(popped(), None);
    era.host.advance(4.0);
    assert_eq!(
        (popped(), era.shared.pop_gate.owner().as_str()),
        (None, "snapshot")
    );
    era.host.advance(6.0);
    assert_eq!(
        (popped(), era.shared.pop_gate.owner().as_str()),
        (Some(Version(12)), "")
    );
    pop(20);
    assert_eq!((popped(), rig.desk.adopted.get()), (Some(Version(20)), 1));
}

#[test]
fn pseudo_locality_pops_follow_the_log_system() {
    let pop = |setting, redirection, locality| {
        let rig = Rig::new(Setup {
            setting,
            ..Setup::default()
        });
        rig.desk.redirection.set(redirection);
        let finished = Pop {
            generation: rig.era.clone(),
            tag: tag(locality, 3),
            to: Version(9),
        }
        .request()
        .now_or_never()
        .expect("nothing suspends on the bench");
        let logs = rig.era.messages.tags();
        let popped: Vec<_> = logs.iter().map(|log| (log.tag, log.popped.get())).collect();
        let reports = [c"TLogPopNoPseudoLocality", c"TLogPopNoLogSystem"]
            .map(|kind| rig.era.host.count(kind));
        (finished, popped, reports)
    };
    let (mapped, backup) = (Locality::LOG_ROUTER_MAPPED.0, Locality::BACKUP.0);
    let router = tag(Locality::LOG_ROUTER.0, 3);
    let (simulated, real) = (Setting::Simulated, Setting::Real);
    let unmapped = Some(Redirection::Unmapped);
    [mapped, backup].into_iter().for_each(|locality| {
        let to = Some(Redirection::To(Version(6)));
        assert_eq!(
            pop(simulated, to, locality),
            (Ok(()), vec![(router, Version(6))], [0, 0])
        );
        assert_eq!(pop(real, None, locality), (Ok(()), vec![], [0, 1]));
        assert_eq!(pop(real, unmapped, locality), (Ok(()), vec![], [1, 0]));
    });
    assert_eq!(pop(simulated, unmapped, mapped), (Ok(()), vec![], [1, 0]));
    assert_eq!(
        pop(simulated, unmapped, backup),
        (Err(Fault::INTERNAL), vec![], [0, 0])
    );
}
