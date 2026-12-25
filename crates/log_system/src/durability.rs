use crustacean_core::version::Version;
use crustacean_runtime::event::Event;
use itertools::Itertools;

use crate::roster::{Draw, Group, Roster};

#[derive(Clone, Copy, Debug)]
pub struct Redundancy {
    anti_quorum: usize,
    replication: usize,
    servers: usize,
}

impl Redundancy {
    pub fn new(servers: usize, replication: usize, anti_quorum: usize) -> Self {
        assert!(
            (1..=servers).contains(&replication) && anti_quorum < replication,
            "every write reaches at least one member of every replica set"
        );
        Self {
            anti_quorum,
            replication,
            servers,
        }
    }

    fn required(&self) -> usize {
        self.servers + 1 + self.anti_quorum - self.replication
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Locked {
    pub end: Version,
    pub known_committed: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reply {
    Silent,
    Locked(Locked),
}

impl Reply {
    fn letter(&self) -> char {
        match self {
            Self::Silent => 'f',
            Self::Locked(_) => 'a',
        }
    }

    fn locked(&self) -> Option<Locked> {
        match self {
            Self::Silent => None,
            Self::Locked(locked) => Some(*locked),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Durable {
    pub known_committed: Version,
    pub end: Version,
}

#[derive(Debug)]
pub struct Conclusion {
    pub durable: Option<Durable>,
    pub events: Vec<Event>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Coverage {
    Complete,
    SilentReplicaSet,
    LaggingReplicaSet,
}

struct SafeRange {
    begin: usize,
    end: usize,
}

pub struct Inquest<'a> {
    pub roster: &'a Roster,
    pub redundancy: Redundancy,
    pub replies: &'a [Reply],
    pub epoch_end: Version,
}

impl Inquest<'_> {
    pub fn conclude(&self, previous_end: Option<Version>, draw: &mut Draw) -> Conclusion {
        let locked = self.locked();
        match self.coverage(locked.len(), draw) {
            Coverage::Complete => self.agree(&locked, previous_end),
            Coverage::SilentReplicaSet => self.undecided(&locked, []),
            Coverage::LaggingReplicaSet => {
                let event = self.described(c"EpochEndBadCombo", &locked);
                self.undecided(&locked, [event])
            }
        }
    }

    fn locked(&self) -> Vec<Locked> {
        self.replies
            .iter()
            .filter_map(Reply::locked)
            .sorted_by_key(|locked| locked.end)
            .collect()
    }

    fn agree(&self, locked: &[Locked], previous_end: Option<Version>) -> Conclusion {
        let absent = self.redundancy.servers - locked.len();
        let safe = SafeRange {
            begin: self.redundancy.anti_quorum.min(locked.len() - 1),
            end: self.redundancy.replication.saturating_sub(absent).max(1),
        };
        let end = locked[safe.begin].end;
        let latest = locked.get(safe.end - 1).map(|locked| locked.end);
        let known = locked.iter().map(|locked| locked.known_committed);
        let durable = Durable {
            known_committed: known.fold(Version(0), Version::max).min(end),
            end,
        };
        let earlier =
            previous_end.is_none_or(|previous| latest.is_some_and(|latest| latest < previous));
        match earlier {
            true => Conclusion {
                durable: Some(durable),
                events: vec![
                    self.counted(c"GetDurableResult", locked)
                        .detail(c"Anti", self.redundancy.anti_quorum)
                        .detail(c"ServerState", self.letters())
                        .detail(c"RecoveryVersion", latest.map_or(-1, |latest| latest.0))
                        .detail(c"EndVersion", end.0)
                        .detail(c"SafeBegin", self.redundancy.anti_quorum)
                        .detail(c"SafeEnd", safe.end)
                        .detail(c"NewSafeBegin", safe.begin)
                        .detail(c"KnownCommittedVersion", durable.known_committed.0)
                        .detail(c"EpochEnd", self.epoch_end.0),
                ],
            },
            false => self.undecided(locked, []),
        }
    }

    fn undecided(&self, locked: &[Locked], reasons: impl IntoIterator<Item = Event>) -> Conclusion {
        let waiting = self.described(c"GetDurableResultWaiting", locked);
        Conclusion {
            durable: None,
            events: reasons.into_iter().chain([waiting]).collect(),
        }
    }

    fn coverage(&self, locked: usize, draw: &mut Draw) -> Coverage {
        let Redundancy {
            anti_quorum,
            replication,
            ..
        } = self.redundancy;
        let (silent, answering): (Vec<usize>, Vec<usize>) =
            (0..self.replies.len()).partition(|server| self.replies[*server] == Reply::Silent);
        let silent_set = silent.len() >= replication && self.roster.satisfied_by(&silent);
        match (locked <= anti_quorum || silent_set, anti_quorum) {
            (true, _) => Coverage::SilentReplicaSet,
            (false, 0) => Coverage::Complete,
            (false, _) => self.lagging_coverage(&silent, &answering, draw),
        }
    }

    fn lagging_coverage(&self, silent: &[usize], answering: &[usize], draw: &mut Draw) -> Coverage {
        let mut group: Group = silent.iter().chain(answering).copied().collect();
        let mut laggards = answering.iter().combinations(self.redundancy.anti_quorum);
        let mut hides_a_commit = || {
            laggards.any(|lagging| {
                let unusable: Vec<usize> = silent.iter().chain(lagging).copied().collect();
                self.roster
                    .missing_among(&mut group, &unusable, draw)
                    .expect("the log servers can satisfy their policy")
                    .is_empty()
            })
        };
        match self.roster.satisfied_by(silent) || hides_a_commit() {
            true => Coverage::LaggingReplicaSet,
            false => Coverage::Complete,
        }
    }

    fn letters(&self) -> String {
        self.replies.iter().map(Reply::letter).collect()
    }

    fn counted(&self, kind: &'static std::ffi::CStr, locked: &[Locked]) -> Event {
        Event::info(kind)
            .detail(c"Required", self.redundancy.required())
            .detail(c"Present", locked.len())
    }

    fn described(&self, kind: &'static std::ffi::CStr, locked: &[Locked]) -> Event {
        self.counted(kind, locked)
            .detail(c"ServerState", self.letters())
    }
}
