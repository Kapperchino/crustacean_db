mod dice;

use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log_system::{
    history::{Generation, History, LogFormat, LogSet, Reach, Status, Uid},
    peek::{
        Everywhere, Fidelity, ForWorker, FormerTag, Popped, Regional, Remote, Removed, Retagged,
        Source, TransactionState,
    },
    placement::{Placement, Realm},
    policy::Policy,
    program::{Cursor, Gathering, Leg, Pace, Program, Reading, Slot, Step, Stretch},
    roster::Attributes,
    satellite::SatelliteTeams,
};
use dice::Dice;
use itertools::Itertools;

const SERVERS: [Uid; 3] = [Uid([1, 1]), Uid([1, 2]), Uid([1, 3])];
const ROUTERS: [Uid; 2] = [Uid([2, 1]), Uid([2, 2])];
const END: Version = Version(1000);

struct Placements {
    regions: [Placement; 2],
    satellite: Placement,
    everywhere: Placement,
    upgraded: Placement,
}

impl Placements {
    fn new() -> Self {
        let servers = vec![Attributes::default(); SERVERS.len()];
        let teams = || -> SatelliteTeams { (0..9).map(|team| vec![team % 3]).collect() };
        let placed =
            |locality| Placement::new(Realm::new(locality, teams()), Policy::One, &servers);
        Self {
            regions: [placed(Locality(0)), placed(Locality(1))],
            satellite: placed(Locality::SATELLITE),
            everywhere: placed(Locality::SPECIAL),
            upgraded: placed(Locality::UPGRADED),
        }
    }

    fn set(&self, locality: Locality, reach: Reach, start: Version) -> LogSet<'_> {
        let placement = match locality {
            Locality::SATELLITE => &self.satellite,
            Locality::SPECIAL => &self.everywhere,
            Locality::UPGRADED => &self.upgraded,
            region => &self.regions[region.0 as usize],
        };
        LogSet {
            locality,
            reach,
            start,
            format: LogFormat(6),
            placement: Some(placement),
            servers: &SERVERS,
            routers: &[],
            backups: &[],
        }
    }

    fn generation(&self, primary: i8, start: Version, dice: &mut Dice) -> Vec<LogSet<'_>> {
        let remote = LogSet {
            routers: &ROUTERS,
            ..self.set(Locality(1 - primary), Reach::Remote, start)
        };
        [
            Some(self.set(Locality(primary), Reach::Local, start)),
            (dice.below(2) == 0).then(|| self.set(Locality::SATELLITE, Reach::Local, start)),
            (dice.below(3) > 0).then_some(remote),
        ]
        .into_iter()
        .flatten()
        .collect()
    }

    fn history(&self, dice: &mut Dice) -> History<'_> {
        let mut starts: Vec<Version> = (0..1 + dice.below(6))
            .map(|_| Version(10 * dice.below(60) as i64))
            .unique()
            .collect();
        starts.sort_unstable_by(|a, b| b.cmp(a));
        let regions = 1 + dice.below(2);
        let ends = [END].into_iter().chain(starts.clone());
        let mut generations: Vec<Generation> = starts
            .iter()
            .zip(ends)
            .map(|(start, end)| Generation {
                sets: self.generation(dice.below(regions) as i8, *start, dice),
                end,
                router_tags: dice.below(2),
                transaction_state_tags: 1 + dice.below(4),
            })
            .collect();
        let latest = generations.remove(0);
        History {
            sets: latest.sets,
            transaction_state_tags: latest.transaction_state_tags,
            old: generations,
            status: Status::Stopped,
            recover_at: Some(Version(END.0 - 1)),
            recovered_at: None,
        }
    }
}

impl Placements {
    fn mixed_sets(&self, start: Version, dice: &mut Dice) -> Vec<LogSet<'_>> {
        let localities = [
            Locality(0),
            Locality(1),
            Locality::SATELLITE,
            Locality::SPECIAL,
            Locality::UPGRADED,
        ];
        (0..1 + dice.below(3))
            .map(|_| {
                let locality = localities[dice.below(localities.len())];
                let reach = [Reach::Remote, Reach::Local, Reach::Local][dice.below(3)];
                let servers: &[Uid] =
                    [&[], &SERVERS[..], &SERVERS[..], &SERVERS[..]][dice.below(4)];
                LogSet {
                    servers,
                    ..self.set(locality, reach, start)
                }
            })
            .collect()
    }

    fn mixed_history(&self, dice: &mut Dice) -> History<'_> {
        let history = self.history(dice);
        let sets = self.mixed_sets(history.sets[0].start, dice);
        let old = history
            .old
            .into_iter()
            .map(|generation| Generation {
                sets: self.mixed_sets(generation.sets[0].start, dice),
                ..generation
            })
            .collect();
        History {
            sets,
            old,
            ..history
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Part {
    generation: usize,
    sets: Vec<usize>,
    best: usize,
    begin: Version,
    end: Version,
}

impl Part {
    fn read_by(leg: &Leg) -> Self {
        Self {
            generation: leg.generation,
            sets: leg.sets.clone(),
            best: leg.best,
            begin: leg.stretch.begin,
            end: leg.stretch.end,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Held {
    ByRegion,
    Everywhere,
}

#[derive(Clone)]
struct Search {
    parts: Vec<Part>,
    reached: Version,
    held: Held,
}

impl Search {
    fn of(history: &History, Stretch { tag, begin, end }: Stretch) -> Option<Vec<Part>> {
        let fresh = Self {
            parts: Vec::new(),
            reached: end,
            held: Held::ByRegion,
        };
        let endless = tag == Tag::TRANSACTION_STATE
            || tag == Tag::CACHE
            || tag.locality == Locality::TRANSACTION_STATE;
        let searched = (0..=history.old.len()).try_fold(fresh, |search, generation| {
            match search.reached <= begin {
                true => Some(search),
                false => search.through(generation, sets(history, generation), tag, begin),
            }
        });
        searched
            .filter(|search| endless || search.reached <= begin)
            .map(|search| search.parts.into_iter().rev().collect())
    }

    fn through(self, generation: usize, sets: &[LogSet], tag: Tag, begin: Version) -> Option<Self> {
        let holders: Vec<usize> = sets
            .iter()
            .positions(|set| {
                let whole = [Locality::SPECIAL, Locality::UPGRADED].contains(&set.locality);
                let usable = set.reach == Reach::Local && !set.servers.is_empty();
                let primary = set.locality != Locality::SATELLITE;
                usable
                    && match tag {
                        Tag::TRANSACTION_STATE => true,
                        Tag::CACHE => primary,
                        tag => match tag.locality {
                            Locality::TRANSACTION_STATE | Locality::LOG_ROUTER => true,
                            Locality::UPGRADED => primary,
                            region => whole || set.locality == region,
                        },
                    }
            })
            .collect();
        let mut localities = sets.iter().map(|set| set.locality);
        let whole = localities.any(|own| own == Locality::SPECIAL || own == Locality::UPGRADED);
        let held = match whole {
            true => Held::Everywhere,
            false => self.held,
        };
        let start = holders.iter().map(|set| sets[*set].start).max();
        match start.map(|start| start.max(begin)) {
            None if generation == 0 => Some(Self { held, ..self }),
            None => (self.parts.is_empty() && self.held == Held::ByRegion).then_some(self),
            Some(start) if start >= self.reached => Some(Self { held, ..self }),
            Some(start) => {
                let primary = |set: &usize| sets[*set].locality != Locality::SATELLITE;
                let part = Part {
                    generation,
                    best: holders.iter().rposition(primary).unwrap_or(0),
                    sets: holders,
                    begin: start,
                    end: self.reached,
                };
                Some(Self {
                    parts: [self.parts, vec![part]].concat(),
                    reached: start,
                    held,
                })
            }
        }
    }
}

struct Opened(Vec<Cursor>);

impl Opened {
    fn from(program: Program) -> Self {
        let steps = program.into_steps().into_iter();
        Self(
            steps
                .filter_map(|step| match step {
                    Step::Report(_) => None,
                    Step::Open(cursor) => Some(cursor),
                })
                .collect(),
        )
    }

    fn cursor(&self, slot: Slot) -> &Cursor {
        &self.0[slot.0]
    }

    fn legs(&self, slot: Slot) -> Option<Vec<&Leg>> {
        match self.cursor(slot) {
            Cursor::Nothing(..) => None,
            Cursor::Leg(leg) => Some(vec![leg]),
            Cursor::Gather { .. } => panic!("a gathering has many tags"),
            Cursor::Chain { links, ends } => {
                let legs: Vec<&Leg> = links
                    .iter()
                    .rev()
                    .flat_map(|link| self.legs(*link).expect("a chain links cursors"))
                    .collect();
                let bounds: Vec<Version> = legs.iter().map(|leg| leg.stretch.end).collect();
                let handed_over: Vec<Version> = ends.iter().rev().copied().collect();
                assert!(bounds.starts_with(&handed_over));
                Some(legs)
            }
        }
    }

    fn assert_tiled(&self, slot: Slot, stretch: Stretch, history: &History) -> bool {
        let legs = self.legs(slot);
        legs.iter().for_each(|legs| {
            let seams = legs.iter().map(|leg| leg.stretch.begin).skip(1);
            let ends = legs.iter().map(|leg| leg.stretch.end);
            assert_eq!(legs[0].stretch.begin, stretch.begin);
            assert!(ends.zip(seams.chain([stretch.end])).all(|(a, b)| a == b));
            legs.iter().for_each(|leg| assert_held(leg, history));
        });
        legs.is_some()
    }
}

fn sets<'a, 'b>(history: &'b History<'a>, generation: usize) -> &'b [LogSet<'a>] {
    match generation {
        0 => &history.sets,
        old => &history.old[old - 1].sets,
    }
}

fn assert_held(leg: &Leg, history: &History) {
    let sets = sets(history, leg.generation);
    let started = leg
        .sets
        .iter()
        .all(|set| sets[*set].start <= leg.stretch.begin);
    assert!(started, "a leg reads what its logs received");
    let next = leg.generation.checked_sub(1);
    let superseded = next.is_some_and(|next| {
        let successors = crate::sets(history, next);
        successors[0].start < leg.stretch.end
    });
    assert!(!superseded, "a leg stops where the next generation starts");
}

fn region_tag(locality: i8) -> Tag {
    Tag {
        locality: Locality(locality),
        id: 5,
    }
}

fn random_begin(dice: &mut Dice) -> Version {
    Version(5 * dice.below(190) as i64)
}

#[test]
fn a_peek_everywhere_reads_each_version_once_or_admits_it_cannot() {
    let placements = Placements::new();
    let answered = (0..20_000)
        .filter(|seed| {
            let mut dice = Dice::seeded(*seed);
            let history = placements.history(&mut dice);
            let stretch = Stretch {
                tag: Tag {
                    locality: Locality::LOG_ROUTER,
                    id: 0,
                },
                begin: random_begin(&mut dice),
                end: END,
            };
            let mut program = Program::default();
            let pace = Pace::Parallel;
            let slot = Everywhere {
                history: &history,
                stretch,
                pace,
            }
            .open(&mut program);
            let answered = Opened::from(program).assert_tiled(slot, stretch, &history);
            let oldest = history.old.last().map_or(&history.sets, |old| &old.sets);
            assert_eq!(answered, oldest[0].start <= stretch.begin, "seed {seed}");
            answered
        })
        .count();
    assert!((5_000..19_000).contains(&answered), "{answered}");
}

#[test]
fn a_peek_everywhere_finds_every_holder_of_its_tag() {
    let placements = Placements::new();
    let tags = [
        Tag::TRANSACTION_STATE,
        Tag::CACHE,
        region_tag(0),
        region_tag(Locality::UPGRADED.0),
        region_tag(Locality::TRANSACTION_STATE.0),
        region_tag(Locality::LOG_ROUTER.0),
    ];
    tags.into_iter().for_each(|tag| {
        let outcomes = (0..10_000).map(|seed| {
            let mut dice = Dice::seeded(seed);
            let history = placements.mixed_history(&mut dice);
            let stretch = Stretch {
                tag,
                begin: random_begin(&mut dice),
                end: END,
            };
            let mut program = Program::default();
            let peek = Everywhere {
                history: &history,
                stretch,
                pace: Pace::Parallel,
            };
            let slot = peek.open(&mut program);
            let opened = Opened::from(program);
            let legs = opened.legs(slot);
            legs.iter().flatten().for_each(|leg| {
                let best = &sets(&history, leg.generation)[leg.sets[leg.best]];
                assert_eq!(leg.reading, Reading::Sets(best.preferred(tag)));
                assert_eq!(leg.stretch.tag, tag);
            });
            let parts: Option<Vec<Part>> =
                legs.map(|legs| legs.into_iter().map(Part::read_by).collect());
            assert_eq!(parts, Search::of(&history, stretch), "{tag} seed {seed}");
            match parts.as_deref() {
                None => "nothing",
                Some([]) => "empty",
                Some([oldest, ..]) if oldest.begin > stretch.begin => "partial",
                Some(_) => "whole",
            }
        });
        let counts = outcomes.counts();
        assert!(counts["whole"] > 1_000, "{tag} {counts:?}");
        assert!(counts["nothing"] > 100, "{tag} {counts:?}");
        let endless = [Tag::TRANSACTION_STATE, Tag::CACHE].contains(&tag)
            || tag.locality == Locality::TRANSACTION_STATE;
        assert_eq!(counts.contains_key("partial"), endless, "{tag} {counts:?}");
    });
}

#[test]
fn logs_from_before_partitioning_also_hold_the_single_state_tag() {
    let placements = Placements::new();
    let tags = |format| {
        let set = LogSet {
            format: LogFormat(format),
            ..placements.set(Locality::SPECIAL, Reach::Local, Version(0))
        };
        let history = History {
            sets: vec![set],
            transaction_state_tags: 2,
            old: Vec::new(),
            status: Status::Stopped,
            recover_at: Some(Version(END.0 - 1)),
            recovered_at: None,
        };
        let read = |region_end| -> Vec<Tag> {
            let mut program = Program::default();
            TransactionState {
                history: &history,
                begin: Version(7),
                region: Locality(0),
                region_end,
                popped: Popped::Kept,
            }
            .open(&mut program);
            let opened = Opened::from(program).0.into_iter();
            opened
                .filter_map(|cursor| match cursor {
                    Cursor::Leg(leg) => Some(leg.stretch.tag),
                    _ => None,
                })
                .collect()
        };
        assert_eq!(read(None), read(Some(END)));
        read(None)
    };
    let partitioned = [0, 1].map(|id| Tag {
        locality: Locality::TRANSACTION_STATE,
        id,
    });
    assert_eq!(tags(4), partitioned);
    assert_eq!(
        tags(3),
        [&partitioned[..], &[Tag::TRANSACTION_STATE]].concat()
    );
}

#[test]
fn a_regional_peek_reads_a_set_that_holds_every_region() {
    let placements = Placements::new();
    [Locality::SPECIAL, Locality::UPGRADED]
        .into_iter()
        .for_each(|whole| {
            let history = History {
                sets: vec![placements.set(whole, Reach::Local, Version(100))],
                transaction_state_tags: 1,
                old: vec![Generation {
                    sets: vec![
                        placements.set(Locality(0), Reach::Local, Version(0)),
                        placements.set(whole, Reach::Local, Version(0)),
                    ],
                    end: Version(100),
                    router_tags: 0,
                    transaction_state_tags: 1,
                }],
                status: Status::Running,
                recover_at: None,
                recovered_at: None,
            };
            let stretch = Stretch {
                tag: region_tag(1),
                begin: Version(50),
                end: END,
            };
            let mut program = Program::default();
            let peek = Regional::new(&history, stretch, Locality::INVALID, Fidelity::Quorum);
            let slot = peek.open(&mut program).expect("every region is held");
            let opened = Opened::from(program);
            let legs = opened.legs(slot).expect("every region is held");
            let read: Vec<_> = legs
                .iter()
                .map(|leg| (leg.generation, leg.sets.clone(), leg.stretch.begin.0))
                .collect();
            assert_eq!(read, [(1, vec![1], 50), (0, vec![0], 100)]);
        });
}

#[test]
fn a_regional_peek_reads_each_version_once_from_one_set_of_its_region() {
    let placements = Placements::new();
    let answered = (0..20_000)
        .filter(|seed| {
            let mut dice = Dice::seeded(*seed);
            let history = placements.history(&mut dice);
            let stretch = Stretch {
                tag: region_tag(dice.below(2) as i8),
                begin: random_begin(&mut dice),
                end: END,
            };
            let mut program = Program::default();
            let peek = Regional::new(&history, stretch, Locality::INVALID, Fidelity::Quorum);
            let slot = peek.open(&mut program);
            let opened = Opened::from(program);
            slot.iter().for_each(|slot| {
                let legs = opened.legs(*slot).expect("a quorum peek reads or fails");
                assert_eq!(legs[0].stretch.begin, stretch.begin, "seed {seed}");
                assert_eq!(legs[legs.len() - 1].stretch.end, END, "seed {seed}");
                legs.iter().tuple_windows().for_each(|(older, newer)| {
                    assert_eq!(older.stretch.end, newer.stretch.begin, "seed {seed}");
                });
                legs.iter().for_each(|leg| {
                    let set = &sets(&history, leg.generation)[leg.sets[0]];
                    assert_eq!(set.locality, stretch.tag.locality, "seed {seed}");
                    assert!(set.start <= leg.stretch.begin, "seed {seed}");
                });
            });
            slot.is_ok()
        })
        .count();
    assert!((2_000..19_000).contains(&answered), "{answered}");
}

#[test]
fn a_remote_peek_reads_routers_back_to_its_beginning() {
    let placements = Placements::new();
    let answered = (0..20_000)
        .filter(|seed| {
            let mut dice = Dice::seeded(*seed);
            let history = placements.history(&mut dice);
            let begin = random_begin(&mut dice);
            let tag = Tag {
                locality: Locality::REMOTE_LOG,
                id: 0,
            };
            let mut program = Program::default();
            let slot = Remote {
                history: &history,
                tag,
                begin,
                last: Some(Version(END.0 - 1)),
                pace: Pace::Parallel,
            }
            .open(&mut program);
            let opened = Opened::from(program);
            let whole = Stretch {
                tag,
                begin,
                end: END,
            };
            let answered = opened.assert_tiled(slot, whole, &history);
            opened
                .legs(slot)
                .into_iter()
                .flatten()
                .for_each(|leg| assert_eq!(leg.reading, Reading::Routers));
            answered
        })
        .count();
    assert!((1_000..19_000).contains(&answered), "{answered}");
}

#[test]
fn transaction_state_comes_from_the_region_and_falls_back_to_everywhere() {
    let placements = Placements::new();
    let sources = (0..20_000).map(|seed| {
        let mut dice = Dice::seeded(seed);
        let history = placements.history(&mut dice);
        let begin = random_begin(&mut dice);
        let region_end = Some(random_begin(&mut dice)).filter(|_| dice.below(4) > 0);
        let mut program = Program::default();
        let slot = TransactionState {
            history: &history,
            begin,
            region: Locality(dice.below(2) as i8),
            region_end,
            popped: Popped::Discardable,
        }
        .open(&mut program);
        let opened = Opened::from(program);
        let tags = history
            .old
            .iter()
            .map(|old| old.transaction_state_tags)
            .fold(history.transaction_state_tags, usize::max);
        match opened.cursor(slot) {
            Cursor::Gather {
                parts,
                begin: from,
                end,
                gathering,
            } => {
                assert_eq!((*from, *end), (begin, END), "seed {seed}");
                assert_eq!(*gathering, Gathering::DiscardableTransactionState);
                assert_eq!(parts.len(), tags, "seed {seed}");
                "whole"
            }
            Cursor::Chain { links, ends } => {
                assert_eq!(ends.iter().copied().next(), region_end, "seed {seed}");
                let spans: Vec<(Version, Version)> = links
                    .iter()
                    .map(|link| match opened.cursor(*link) {
                        Cursor::Gather { begin, end, .. } => (*begin, *end),
                        other => panic!("{other:?} is not a gathering"),
                    })
                    .collect();
                assert_eq!(spans, [(ends[0], END), (begin, ends[0])], "seed {seed}");
                "halves"
            }
            other => panic!("{other:?} does not gather the state tags"),
        }
    });
    let counts = sources.counts();
    assert!(
        counts["whole"] > 1_000 && counts["halves"] > 1_000,
        "{counts:?}"
    );
}

#[test]
fn a_retagged_server_reads_each_former_tag_for_its_own_period() {
    let placements = Placements::new();
    let sets = vec![placements.set(Locality(0), Reach::Local, Version(0))];
    let history = History {
        sets,
        transaction_state_tags: 1,
        old: Vec::new(),
        status: Status::Running,
        recover_at: None,
        recovered_at: None,
    };
    let former = [(300, 2), (200, 1), (100, 0)].map(|(until, id)| FormerTag {
        until: Version(until),
        tag: Tag {
            locality: Locality(0),
            id,
        },
    });
    let read = |begin: i64| -> Vec<(u16, i64, i64)> {
        let mut program = Program::default();
        let slot = Retagged {
            history: &history,
            tag: region_tag(0),
            begin: Version(begin),
            former: &former,
        }
        .open(&mut program)
        .expect("the region has logs");
        let opened = Opened::from(program);
        let legs = opened.legs(slot).expect("the region has logs");
        legs.iter()
            .map(|leg| {
                let Stretch { tag, begin, end } = leg.stretch;
                (tag.id, begin.0, end.0)
            })
            .collect()
    };
    assert_eq!(read(300), [(5, 300, i64::MAX)]);
    assert_eq!(read(250), [(2, 250, 300), (5, 300, i64::MAX)]);
    assert_eq!(
        read(50),
        [
            (0, 50, 100),
            (1, 100, 200),
            (2, 200, 300),
            (5, 300, i64::MAX)
        ]
    );
}

#[test]
fn a_worker_reads_the_generation_that_employs_it() {
    let placements = Placements::new();
    let worker = ROUTERS[1];
    let tag = Tag {
        locality: Locality::LOG_ROUTER,
        id: 1,
    };
    let remote = LogSet {
        routers: &ROUTERS,
        ..placements.set(Locality(1), Reach::Remote, Version(0))
    };
    let local = |start| {
        vec![
            placements.set(Locality(0), Reach::Local, Version(start)),
            placements.set(Locality::SATELLITE, Reach::Local, Version(start)),
        ]
    };
    let employing = |start| local(start).into_iter().chain([remote]).collect();
    let old = |sets, end| Generation {
        sets,
        end: Version(end),
        router_tags: 2,
        transaction_state_tags: 1,
    };
    let history = |sets, old, status| History {
        sets,
        transaction_state_tags: 1,
        old,
        status,
        recover_at: None,
        recovered_at: Some(Version(499)),
    };
    let read = |history: History, source| {
        let mut program = Program::default();
        let slot = ForWorker {
            history: &history,
            worker,
            tag,
            begin: Version(7),
            source,
        }
        .open(&mut program);
        let opened = Opened::from(program);
        opened.legs(slot).map(|legs| legs[0].clone())
    };
    let running = history(employing(0), vec![], Status::Running);
    let near = read(running.clone(), Source::Satellite).expect("employed");
    assert_eq!((near.sets, near.reading), (vec![1], Reading::Server(2)));
    let far = read(running, Source::Primary).expect("employed");
    assert_eq!((far.sets, far.reading), (vec![0], Reading::Server(1)));
    let stopped = history(employing(0), vec![], Status::Stopped);
    let merged = read(stopped, Source::Satellite).expect("employed");
    assert_eq!((merged.sets, merged.best), (vec![0, 1], 1));
    let latest_old = history(local(500), vec![old(employing(0), 500)], Status::Running);
    let recovered = read(latest_old, Source::Primary).expect("employed");
    assert_eq!(
        (recovered.generation, recovered.stretch.end),
        (1, Version(500))
    );
    let unknown = history(local(0), vec![], Status::Running);
    assert_eq!(read(unknown, Source::Primary), None);
}

#[test]
fn a_regional_peek_without_its_region_is_told_the_worker_was_removed() {
    let placements = Placements::new();
    let sets = vec![placements.set(Locality(0), Reach::Local, Version(0))];
    let history = History {
        sets,
        transaction_state_tags: 1,
        old: Vec::new(),
        status: Status::Running,
        recover_at: None,
        recovered_at: None,
    };
    let stretch = Stretch {
        tag: region_tag(1),
        begin: Version(0),
        end: END,
    };
    let open = |fidelity| {
        let mut program = Program::default();
        Regional::new(&history, stretch, Locality::INVALID, fidelity).open(&mut program)
    };
    assert_eq!(open(Fidelity::Quorum), Err(Removed));
    assert_eq!(open(Fidelity::OneServer), Ok(Slot(0)));
}
