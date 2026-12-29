use std::collections::VecDeque;

use crustacean_core::version::Version;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Batch {
    Empty,
    Mutations,
    Rollback { to: Version },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Rollback {
    to: Version,
    at: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Side {
    Storage,
    Test,
}

impl Side {
    pub fn other(self) -> Self {
        match self {
            Self::Storage => Self::Test,
            Self::Test => Self::Storage,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Mismatch {
    pub storage: Version,
    pub test: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Alike,
    Different(Mismatch),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Flow {
    Open,
    Ended,
}

#[derive(Clone, Debug)]
struct Summary {
    versions: VecDeque<Version>,
    flow: Flow,
}

impl Default for Summary {
    fn default() -> Self {
        Self {
            versions: VecDeque::new(),
            flow: Flow::Open,
        }
    }
}

impl Summary {
    fn wants_more(&self) -> bool {
        self.flow == Flow::Open && self.versions.is_empty()
    }

    fn front(&self) -> Version {
        match (self.flow, self.versions.front()) {
            (Flow::Open, Some(version)) => *version,
            _ => Version::NONE,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Progress {
    Comparing,
    Complete,
}

#[derive(Clone, Debug)]
pub struct FeedCheck {
    storage: Summary,
    test: Summary,
    rollbacks: VecDeque<Rollback>,
    popped: Version,
    progress: Progress,
    matches: i64,
    last_match: Version,
}

impl FeedCheck {
    pub fn starting_at(begin: Version) -> Self {
        Self {
            storage: Summary::default(),
            test: Summary::default(),
            rollbacks: VecDeque::new(),
            popped: Version::NONE,
            progress: Progress::Comparing,
            matches: 0,
            last_match: Version(begin.0 - 1),
        }
    }

    pub fn matches(&self) -> i64 {
        self.matches
    }

    pub fn last_match(&self) -> Version {
        self.last_match
    }

    pub fn popped(&self) -> Version {
        self.popped
    }

    pub fn is_complete(&self) -> bool {
        self.progress == Progress::Complete
    }

    pub fn complete(&mut self) {
        self.progress = Progress::Complete;
    }

    pub fn pop(&mut self, version: Version) {
        self.popped = self.popped.max(version);
    }

    pub fn wants(&mut self, version: Version, batch: Batch) -> bool {
        match (self.progress, batch) {
            (Progress::Complete, _) | (Progress::Comparing, Batch::Empty) => false,
            (Progress::Comparing, Batch::Mutations) => true,
            (Progress::Comparing, Batch::Rollback { to }) => {
                self.roll_back(Rollback { to, at: version });
                false
            }
        }
    }

    fn roll_back(&mut self, rollback: Rollback) {
        let latest = self.rollbacks.back().copied();
        if latest.is_none_or(|latest| latest.at < rollback.at) {
            assert!(latest.is_none_or(|latest| latest.at <= rollback.to));
            self.rollbacks.push_back(rollback);
        }
    }

    fn summary(&mut self, side: Side) -> &mut Summary {
        match side {
            Side::Storage => &mut self.storage,
            Side::Test => &mut self.test,
        }
    }

    pub fn add(&mut self, side: Side, version: Version) {
        self.summary(side).versions.push_back(version);
    }

    pub fn end(&mut self, side: Side) {
        self.summary(side).flow = Flow::Ended;
    }

    pub fn wants_more(&mut self, side: Side) -> bool {
        self.summary(side).wants_more()
    }

    pub fn has_ended(&mut self, side: Side) -> bool {
        self.summary(side).flow == Flow::Ended
    }

    pub fn is_waiting_for_test(&self) -> bool {
        !self.storage.wants_more()
    }

    fn is_void(&self, version: Version) -> bool {
        let rolled_back = self
            .rollbacks
            .iter()
            .find(|rollback| version < rollback.at || version <= rollback.to)
            .is_some_and(|rollback| version > rollback.to);
        version < self.popped || rolled_back
    }

    fn skip_void(&mut self, side: Side) {
        while self
            .summary(side)
            .versions
            .front()
            .copied()
            .is_some_and(|version| self.is_void(version))
        {
            self.summary(side).versions.pop_front();
        }
    }

    fn pair(&self) -> Option<Mismatch> {
        let (storage, test) = (self.storage.versions.front(), self.test.versions.front());
        storage.zip(test).map(|(storage, test)| Mismatch {
            storage: *storage,
            test: *test,
        })
    }

    fn accept(&mut self, version: Version) {
        self.matches += 1;
        self.last_match = version;
        self.storage.versions.pop_front();
        self.test.versions.pop_front();
        while self
            .rollbacks
            .front()
            .is_some_and(|first| first.at <= version)
        {
            self.rollbacks.pop_front();
        }
    }

    pub fn compare(&mut self) -> Verdict {
        self.skip_void(Side::Storage);
        self.skip_void(Side::Test);
        while let Some(pair) = self.pair().filter(|pair| pair.storage == pair.test) {
            self.accept(pair.storage);
        }
        let leftover = |ended: &Summary, other: &Summary| {
            ended.flow == Flow::Ended && !other.versions.is_empty()
        };
        let one_sided = leftover(&self.storage, &self.test) || leftover(&self.test, &self.storage);
        match (self.pair(), one_sided) {
            (Some(pair), _) => Verdict::Different(pair),
            (None, true) => Verdict::Different(Mismatch {
                storage: self.storage.front(),
                test: self.test.front(),
            }),
            (None, false) => {
                assert!(self.storage.flow == Flow::Open || self.test.flow == Flow::Open);
                Verdict::Alike
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fed(storage: &[i64], test: &[i64]) -> FeedCheck {
        let mut check = FeedCheck::starting_at(Version(1));
        storage
            .iter()
            .for_each(|version| check.add(Side::Storage, Version(*version)));
        test.iter()
            .for_each(|version| check.add(Side::Test, Version(*version)));
        check
    }

    #[test]
    fn equal_versions_match_one_by_one() {
        let mut check = fed(&[3, 5, 9], &[3, 5]);
        assert_eq!(check.compare(), Verdict::Alike);
        assert_eq!((check.matches(), check.last_match()), (2, Version(5)));
        check.add(Side::Test, Version(8));
        assert_eq!(
            check.compare(),
            Verdict::Different(Mismatch {
                storage: Version(9),
                test: Version(8)
            })
        );
    }

    #[test]
    fn popped_and_rolled_back_versions_do_not_count() {
        let mut check = fed(&[2, 12, 20], &[20]);
        check.pop(Version(5));
        let rollback = Batch::Rollback { to: Version(10) };
        assert!(!check.wants(Version(15), rollback));
        assert!(!check.wants(Version(15), rollback));
        assert_eq!(check.compare(), Verdict::Alike);
        assert_eq!(check.matches(), 1);
    }

    #[test]
    fn a_side_that_ended_has_nothing_left_to_match() {
        let mut check = fed(&[], &[4]);
        check.end(Side::Storage);
        assert_eq!(
            check.compare(),
            Verdict::Different(Mismatch {
                storage: Version::NONE,
                test: Version(4)
            })
        );
    }

    #[test]
    fn a_complete_check_takes_nothing() {
        let mut check = fed(&[], &[]);
        assert!(check.wants(Version(1), Batch::Mutations));
        assert!(!check.wants(Version(1), Batch::Empty));
        check.complete();
        assert!(!check.wants(Version(1), Batch::Mutations));
    }
}
