use std::borrow::Cow;

use crustacean_core::{error::ErrorCode, system::METADATA_VERSION};

use crate::admission::{Addressing, Atomic, Operation, Writer};

const FIRST_API_WITH_STRICT_RANGES: i32 = 300;
const FIRST_API_THAT_READS_SPECIAL_KEYS: i32 = 630;
const FIRST_API_THAT_WRITES_SPECIAL_KEYS: i32 = 700;
const SPECIAL_KEYS: &[u8] = b"\xff\xff";
const END_OF_SPECIAL_KEYS: &[u8] = b"\xff\xff\xff";
const END_OF_METADATA_VERSION: &[u8] = b"\xff/metadataVersion\x00";
const UNLIMITED: i32 = -1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Stage {
    Open,
    Committing,
    Reset,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum OwnWrites {
    Shown,
    Ignored,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Claim {
    Conflicting,
    Free,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Sizes {
    pub mutation: usize,
    pub range: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Caller<'a> {
    pub stage: Stage,
    pub own_writes: OwnWrites,
    pub claim: Claim,
    pub writer: Writer<'a>,
    pub end_of_reads: &'a [u8],
    pub sizes: Sizes,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Isolation {
    Serializable,
    Snapshot,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Extent {
    pub rows: i32,
    pub least_rows: i32,
    pub bytes: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Anchor {
    Before,
    After,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bound<'a> {
    pub key: &'a [u8],
    pub anchor: Anchor,
    pub offset: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scan<'a> {
    pub begin: Bound<'a>,
    pub end: Bound<'a>,
    pub extent: Extent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum KeyErrand {
    Read,
    Find,
    Watch,
    Clear,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum RangeErrand {
    Survey,
    ReadGranules,
    NoteRead,
    ClaimWrite,
    Clear,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Legacy {
    Status,
    ClusterFile,
    ConnectionString,
    WorkerInterfaces,
    Reboot,
    Suspend,
    RebootAndCheck,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    Proceed,
    ProceedWithin { begin: usize, end: usize },
    Nothing,
    Exhausted,
    Inverted,
    SpecialKeys,
    Legacy(Legacy),
    UsedDuringCommit,
    AlreadyReset,
    Refused(ErrorCode),
    Impossible(ErrorCode),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Verdict {
    pub answer: Answer,
    pub weight: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Change {
    pub atomic: Atomic,
    pub weight: i64,
}

impl From<Answer> for Verdict {
    fn from(answer: Answer) -> Self {
        Self { answer, weight: 0 }
    }
}

impl Extent {
    fn is_reached(self) -> bool {
        self.rows == 0 || (self.bytes == 0 && self.least_rows == 0)
    }

    fn is_valid(self) -> bool {
        self.rows >= UNLIMITED
            && self.bytes >= UNLIMITED
            && self.least_rows >= 0
            && (self.rows == UNLIMITED || self.least_rows <= self.rows)
    }
}

impl Bound<'_> {
    fn settled(&self) -> Cow<'_, [u8]> {
        match self.anchor {
            Anchor::After if self.key != SPECIAL_KEYS => [self.key, b"\x00"].concat().into(),
            Anchor::Before | Anchor::After => self.key.into(),
        }
    }

    fn reaches(&self, other: &Self) -> bool {
        self.offset >= other.offset && self.settled() >= other.settled()
    }
}

impl Scan<'_> {
    fn is_special(&self) -> bool {
        is_special(self.begin.key) && (SPECIAL_KEYS..=END_OF_SPECIAL_KEYS).contains(&self.end.key)
    }
}

impl Legacy {
    fn read(key: &[u8]) -> Option<Self> {
        match key {
            b"\xff\xff/status/json" => Some(Self::Status),
            b"\xff\xff/cluster_file_path" => Some(Self::ClusterFile),
            b"\xff\xff/connection_string" => Some(Self::ConnectionString),
            _ => None,
        }
    }

    fn scanned(key: &[u8]) -> Option<Self> {
        (key == b"\xff\xff/worker_interfaces").then_some(Self::WorkerInterfaces)
    }

    fn written(key: &[u8]) -> Option<Self> {
        match key {
            b"\xff\xff/reboot_worker" => Some(Self::Reboot),
            b"\xff\xff/suspend_worker" => Some(Self::Suspend),
            b"\xff\xff/reboot_and_check_worker" => Some(Self::RebootAndCheck),
            _ => None,
        }
    }
}

fn is_special(key: &[u8]) -> bool {
    (SPECIAL_KEYS..END_OF_SPECIAL_KEYS).contains(&key)
}

fn weight(size: usize) -> i64 {
    size as i64
}

fn admitted(judged: Result<Answer, Answer>) -> Verdict {
    judged.unwrap_or_else(|refusal| refusal).into()
}

impl Caller<'_> {
    fn may_write(&self) -> Result<(), Answer> {
        (self.stage != Stage::Committing)
            .then_some(())
            .ok_or(Answer::UsedDuringCommit)
    }

    fn may_read(&self) -> Result<(), Answer> {
        self.may_write()?;
        (self.stage != Stage::Reset)
            .then_some(())
            .ok_or(Answer::AlreadyReset)
    }

    fn ends_of_reads_hold<'a>(
        &self,
        keys: impl IntoIterator<Item = &'a [u8]>,
    ) -> Result<(), Answer> {
        keys.into_iter()
            .all(|key| key <= self.end_of_reads)
            .then_some(())
            .ok_or(Answer::Refused(ErrorCode::KEY_OUTSIDE_LEGAL_RANGE))
    }

    fn claimed(&self, size: usize) -> usize {
        match self.claim {
            Claim::Conflicting => self.sizes.range + size,
            Claim::Free => 0,
        }
    }

    fn within(&self, begin: &[u8], end: &[u8]) -> (Answer, usize) {
        match self.writer.limits.shortened(begin, end) {
            Some((begin, end)) => {
                let (begin, end) = (begin.len(), end.len());
                (Answer::ProceedWithin { begin, end }, begin + end)
            }
            None => (Answer::Nothing, 0),
        }
    }

    pub fn call(&self) -> Verdict {
        admitted(self.may_read().map(|()| Answer::Proceed))
    }

    pub fn note(&self) -> Verdict {
        admitted(self.may_write().map(|()| Answer::Proceed))
    }

    pub fn key(&self, errand: KeyErrand, key: &[u8]) -> Verdict {
        match errand {
            KeyErrand::Read => admitted(self.read(key)),
            KeyErrand::Find => admitted(self.find(key)),
            KeyErrand::Watch => admitted(self.watch(key)),
            KeyErrand::Clear => self.clear(key).unwrap_or_else(Verdict::from),
        }
    }

    fn read(&self, key: &[u8]) -> Result<Answer, Answer> {
        match self.writer.api_version >= FIRST_API_THAT_READS_SPECIAL_KEYS {
            true => (!is_special(key)).then_some(()).ok_or(Answer::SpecialKeys),
            false => Legacy::read(key).map_or(Ok(()), |legacy| Err(Answer::Legacy(legacy))),
        }?;
        self.may_read()?;
        (key < self.end_of_reads || key == METADATA_VERSION)
            .then_some(())
            .ok_or(Answer::Refused(ErrorCode::KEY_OUTSIDE_LEGAL_RANGE))?;
        let longest = self.writer.limits.longest(key, Addressing::Raw);
        (key.len() <= longest)
            .then_some(())
            .ok_or(Answer::Nothing)?;
        Ok(Answer::Proceed)
    }

    fn find(&self, key: &[u8]) -> Result<Answer, Answer> {
        self.may_read()?;
        self.ends_of_reads_hold([key])?;
        Ok(Answer::Proceed)
    }

    fn watch(&self, key: &[u8]) -> Result<Answer, Answer> {
        self.may_read()?;
        (self.own_writes == OwnWrites::Shown)
            .then_some(())
            .ok_or(Answer::Refused(ErrorCode::WATCHES_DISABLED))?;
        let is_beyond_reads = key >= self.end_of_reads
            && key != METADATA_VERSION
            && self.writer.api_version >= FIRST_API_WITH_STRICT_RANGES;
        (key < SPECIAL_KEYS && !is_beyond_reads)
            .then_some(())
            .ok_or(Answer::Refused(ErrorCode::KEY_OUTSIDE_LEGAL_RANGE))?;
        let longest = self.writer.limits.longest(key, self.writer.addressing);
        (key.len() <= longest)
            .then_some(())
            .ok_or(Answer::Refused(ErrorCode::KEY_TOO_LARGE))?;
        Ok(Answer::Proceed)
    }

    fn clear(&self, key: &[u8]) -> Result<Verdict, Answer> {
        self.may_write()?;
        let is_special =
            is_special(key) && self.writer.api_version >= FIRST_API_THAT_WRITES_SPECIAL_KEYS;
        (!is_special).then_some(()).ok_or(Answer::SpecialKeys)?;
        (key < self.writer.first_forbidden_key)
            .then_some(())
            .ok_or(Answer::Refused(ErrorCode::KEY_OUTSIDE_LEGAL_RANGE))?;
        let longest = self.writer.limits.longest(key, Addressing::Raw);
        (key.len() <= longest)
            .then_some(())
            .ok_or(Answer::Nothing)?;
        let size = 2 * key.len() + 1;
        Ok(match self.own_writes {
            OwnWrites::Ignored => Answer::Proceed.into(),
            OwnWrites::Shown => Verdict {
                answer: Answer::Proceed,
                weight: weight(size + self.sizes.range + self.claimed(size)),
            },
        })
    }

    pub fn range(&self, errand: RangeErrand, begin: &[u8], end: &[u8]) -> Verdict {
        let judged = match errand {
            RangeErrand::Survey => self.survey(begin, end),
            RangeErrand::ReadGranules => self.read_granules(begin, end),
            RangeErrand::NoteRead => self.note_read(begin, end),
            RangeErrand::ClaimWrite => self.claim_write(begin, end),
            RangeErrand::Clear => self.clear_range(begin, end),
        };
        judged.unwrap_or_else(Verdict::from)
    }

    fn survey(&self, begin: &[u8], end: &[u8]) -> Result<Verdict, Answer> {
        self.may_read()?;
        self.ends_of_reads_hold([begin, end])?;
        Ok(Answer::Proceed.into())
    }

    fn read_granules(&self, begin: &[u8], end: &[u8]) -> Result<Verdict, Answer> {
        (self.own_writes == OwnWrites::Ignored)
            .then_some(())
            .ok_or(Answer::Refused(ErrorCode::BLOB_GRANULE_NO_RYW))?;
        self.survey(begin, end)
    }

    fn is_strict(&self) -> bool {
        self.writer.api_version >= FIRST_API_WITH_STRICT_RANGES
    }

    fn note_read(&self, begin: &[u8], end: &[u8]) -> Result<Verdict, Answer> {
        self.may_write()?;
        if self.is_strict() && (begin, end) != (METADATA_VERSION, END_OF_METADATA_VERSION) {
            self.ends_of_reads_hold([begin, end])?;
        }
        let (answer, size) = self.within(begin, end);
        Ok(match (answer, self.own_writes) {
            (Answer::ProceedWithin { .. }, OwnWrites::Ignored) => Verdict {
                answer,
                weight: weight(size + self.sizes.range),
            },
            _ => answer.into(),
        })
    }

    fn ends_of_writes_hold(&self, begin: &[u8], end: &[u8]) -> Result<(), Answer> {
        (begin.max(end) <= self.writer.first_forbidden_key)
            .then_some(())
            .ok_or(Answer::Refused(ErrorCode::KEY_OUTSIDE_LEGAL_RANGE))
    }

    fn claim_write(&self, begin: &[u8], end: &[u8]) -> Result<Verdict, Answer> {
        self.may_write()?;
        if self.is_strict() {
            self.ends_of_writes_hold(begin, end)?;
        }
        let (answer, size) = self.within(begin, end);
        Ok(match answer {
            Answer::ProceedWithin { .. } => Verdict {
                answer,
                weight: weight(size + self.sizes.range),
            },
            _ => answer.into(),
        })
    }

    fn clear_range(&self, begin: &[u8], end: &[u8]) -> Result<Verdict, Answer> {
        self.may_write()?;
        let is_special = SPECIAL_KEYS <= begin
            && end <= END_OF_SPECIAL_KEYS
            && self.writer.api_version >= FIRST_API_THAT_WRITES_SPECIAL_KEYS;
        (!is_special).then_some(()).ok_or(Answer::SpecialKeys)?;
        self.ends_of_writes_hold(begin, end)?;
        let size = begin.len() + end.len();
        let answer = match self.own_writes {
            OwnWrites::Shown => self.within(begin, end).0,
            OwnWrites::Ignored => Answer::Proceed,
        };
        Ok(Verdict {
            answer,
            weight: weight(size + self.sizes.mutation + self.claimed(size)),
        })
    }

    pub fn scan(&self, scan: &Scan<'_>) -> Verdict {
        admitted(self.scanned(scan))
    }

    pub fn scan_mapped(&self, scan: &Scan<'_>, isolation: Isolation) -> Verdict {
        let judged = self.scanned(scan).map_err(|answer| match answer {
            Answer::SpecialKeys | Answer::Legacy(_) => {
                Answer::Impossible(ErrorCode::CLIENT_INVALID_OPERATION)
            }
            _ => answer,
        });
        let is_supported =
            isolation == Isolation::Serializable && self.own_writes == OwnWrites::Shown;
        admitted(judged.and_then(|answer| match is_supported {
            true => Ok(answer),
            false => Err(Answer::Impossible(ErrorCode::UNSUPPORTED_OPERATION)),
        }))
    }

    fn scanned(&self, scan: &Scan<'_>) -> Result<Answer, Answer> {
        match self.writer.api_version >= FIRST_API_THAT_READS_SPECIAL_KEYS {
            true => (!scan.is_special())
                .then_some(())
                .ok_or(Answer::SpecialKeys),
            false => {
                Legacy::scanned(scan.begin.key).map_or(Ok(()), |legacy| Err(Answer::Legacy(legacy)))
            }
        }?;
        self.may_read()?;
        self.ends_of_reads_hold([scan.begin.key, scan.end.key])?;
        (!scan.extent.is_reached())
            .then_some(())
            .ok_or(Answer::Exhausted)?;
        scan.extent
            .is_valid()
            .then_some(())
            .ok_or(Answer::Refused(ErrorCode::RANGE_LIMITS_INVALID))?;
        (!scan.begin.reaches(&scan.end))
            .then_some(())
            .ok_or(Answer::Inverted)?;
        Ok(Answer::Proceed)
    }

    pub fn set(&self, key: &[u8], value: &[u8]) -> Verdict {
        self.may_set(key).map_or_else(Verdict::from, |()| Verdict {
            answer: match self.own_writes {
                OwnWrites::Shown => self
                    .writer
                    .limits
                    .admit(key, value, self.writer.addressing)
                    .map_or_else(Answer::Refused, |()| Answer::Proceed),
                OwnWrites::Ignored => Answer::Proceed,
            },
            weight: self.mutation_weight(key.len() + value.len(), self.conflict_of(key)),
        })
    }

    fn may_set(&self, key: &[u8]) -> Result<(), Answer> {
        (key != METADATA_VERSION)
            .then_some(())
            .ok_or(Answer::Impossible(ErrorCode::CLIENT_INVALID_OPERATION))?;
        match self.writer.api_version >= FIRST_API_THAT_WRITES_SPECIAL_KEYS {
            true => (!is_special(key)).then_some(()).ok_or(Answer::SpecialKeys),
            false => Legacy::written(key).map_or(Ok(()), |legacy| Err(Answer::Legacy(legacy))),
        }?;
        self.may_write()?;
        (key < self.writer.first_forbidden_key)
            .then_some(())
            .ok_or(Answer::Refused(ErrorCode::KEY_OUTSIDE_LEGAL_RANGE))
    }

    fn mutation_weight(&self, stored: usize, conflict: usize) -> i64 {
        weight(stored + self.sizes.mutation + conflict)
    }

    fn conflict_of(&self, key: &[u8]) -> usize {
        self.claimed(2 * key.len() + 1)
    }

    pub fn change(&self, code: u32, key: &[u8], operand: &[u8]) -> Result<Change, Answer> {
        self.may_write()?;
        let atomic = self
            .writer
            .admit(code, key, operand)
            .map_err(Answer::Refused)?;
        let conflict = match atomic.operation {
            Operation::SetVersionstampedKey => 0,
            _ => self.conflict_of(key),
        };
        let stored = key.len() + atomic.key_padding + operand.len() + atomic.operand_padding;
        Ok(Change {
            atomic,
            weight: self.mutation_weight(stored, conflict),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admission::Limits;

    const LATEST: i32 = 730;
    const SIZES: Sizes = Sizes {
        mutation: 40,
        range: 24,
    };

    fn caller(api_version: i32) -> Caller<'static> {
        Caller {
            stage: Stage::Open,
            own_writes: OwnWrites::Shown,
            claim: Claim::Conflicting,
            writer: Writer {
                api_version,
                addressing: Addressing::Plain,
                first_forbidden_key: b"\xff",
                limits: Limits {
                    key: 8,
                    system_key: 30,
                    tenant_prefix: 4,
                    value: 10,
                },
            },
            end_of_reads: b"\xff",
            sizes: SIZES,
        }
    }

    fn scan<'a>(begin: &'a [u8], end: &'a [u8], extent: Extent) -> Scan<'a> {
        let bound = |key| Bound {
            key,
            anchor: Anchor::Before,
            offset: 1,
        };
        Scan {
            begin: bound(begin),
            end: bound(end),
            extent,
        }
    }

    const EVERYTHING: Extent = Extent {
        rows: UNLIMITED,
        least_rows: 0,
        bytes: UNLIMITED,
    };

    #[test]
    fn special_keys_are_answered_before_the_state_of_the_transaction() {
        let committing = Caller {
            stage: Stage::Committing,
            ..caller(LATEST)
        };
        let read = |caller: Caller<'_>, key: &[u8]| caller.key(KeyErrand::Read, key).answer;
        assert_eq!(read(committing, b"\xff\xff/x"), Answer::SpecialKeys);
        assert_eq!(read(committing, b"a"), Answer::UsedDuringCommit);
        assert_eq!(
            committing.key(KeyErrand::Clear, b"\xff\xff/x").answer,
            Answer::UsedDuringCommit
        );
        let old = caller(610);
        assert_eq!(
            read(old, b"\xff\xff/status/json"),
            Answer::Legacy(Legacy::Status)
        );
        assert_eq!(
            read(old, b"\xff\xff/x"),
            Answer::Refused(ErrorCode::KEY_OUTSIDE_LEGAL_RANGE)
        );
    }

    #[test]
    fn a_read_beyond_the_longest_key_finds_nothing() {
        let read = |key: &[u8]| caller(LATEST).key(KeyErrand::Read, key).answer;
        assert_eq!(read(&[b'a'; 12]), Answer::Proceed);
        assert_eq!(read(&[b'a'; 13]), Answer::Nothing);
        assert_eq!(read(METADATA_VERSION), Answer::Proceed);
        assert_eq!(
            read(b"\xff"),
            Answer::Refused(ErrorCode::KEY_OUTSIDE_LEGAL_RANGE)
        );
    }

    #[test]
    fn scans_stop_at_their_limits_before_they_are_checked() {
        let judge = |begin: &[u8], end: &[u8], extent| {
            caller(LATEST).scan(&scan(begin, end, extent)).answer
        };
        let limited = |rows, least_rows, bytes| Extent {
            rows,
            least_rows,
            bytes,
        };
        assert_eq!(judge(b"a", b"b", EVERYTHING), Answer::Proceed);
        assert_eq!(judge(b"b", b"a", limited(0, 5, -9)), Answer::Exhausted);
        assert_eq!(judge(b"a", b"b", limited(5, 1, 0)), Answer::Proceed);
        assert_eq!(
            judge(b"a", b"b", limited(5, 6, 10)),
            Answer::Refused(ErrorCode::RANGE_LIMITS_INVALID)
        );
        assert_eq!(judge(b"b", b"b", EVERYTHING), Answer::Inverted);
        assert_eq!(
            judge(b"\xff\xff", b"\xff\xff\xff", EVERYTHING),
            Answer::SpecialKeys
        );
    }

    #[test]
    fn a_bound_after_a_key_starts_at_the_following_key() {
        let after = |key| Bound {
            key,
            anchor: Anchor::After,
            offset: 1,
        };
        let before = |key| Bound {
            key,
            anchor: Anchor::Before,
            offset: 1,
        };
        assert!(after(b"a").reaches(&before(b"a\x00")));
        assert!(!before(b"a").reaches(&after(b"a")));
        assert!(before(b"\xff\xff").reaches(&after(b"\xff\xff")));
    }

    #[test]
    fn mapped_scans_need_own_writes_and_serializable_reads() {
        let asked = scan(b"a", b"b", EVERYTHING);
        let judge = |caller: Caller<'_>, isolation| caller.scan_mapped(&asked, isolation).answer;
        let unsupported = Answer::Impossible(ErrorCode::UNSUPPORTED_OPERATION);
        assert_eq!(
            judge(caller(LATEST), Isolation::Serializable),
            Answer::Proceed
        );
        assert_eq!(judge(caller(LATEST), Isolation::Snapshot), unsupported);
        let direct = Caller {
            own_writes: OwnWrites::Ignored,
            ..caller(LATEST)
        };
        assert_eq!(judge(direct, Isolation::Serializable), unsupported);
    }

    #[test]
    fn writes_weigh_what_they_store_and_what_they_claim() {
        let set = caller(LATEST).set(b"ab", b"xyz");
        assert_eq!(set.weight, 5 + 40 + 24 + 5);
        let free = Caller {
            claim: Claim::Free,
            ..caller(LATEST)
        };
        assert_eq!(free.set(b"ab", b"xyz").weight, 45);
        let oversized = caller(LATEST).set(&[b'a'; 9], b"");
        assert_eq!(oversized.answer, Answer::Refused(ErrorCode::KEY_TOO_LARGE));
        assert_eq!(oversized.weight, 9 + 40 + 24 + 19);
        assert_eq!(
            caller(LATEST).key(KeyErrand::Clear, b"ab").weight,
            5 + 24 + 24 + 5
        );
        let empty = caller(LATEST).range(RangeErrand::Clear, b"b", b"b");
        assert_eq!(empty.answer, Answer::Nothing);
        assert_eq!(empty.weight, 2 + 40 + 24 + 2);
    }

    #[test]
    fn stamped_keys_claim_nothing_of_their_own() {
        let change = |code, operand: &[u8]| {
            caller(LATEST)
                .change(code, b"ab", operand)
                .map(|change| change.weight)
        };
        assert_eq!(change(Operation::Add as u32, b"1"), Ok(3 + 40 + 24 + 5));
        assert_eq!(
            change(Operation::SetVersionstampedKey as u32, b"1"),
            Ok(3 + 40)
        );
    }

    #[test]
    fn long_ranges_are_shortened_when_they_are_noted() {
        let long = [b'a'; 20];
        let noted = caller(LATEST).range(RangeErrand::NoteRead, b"a", &long);
        assert_eq!(noted.answer, Answer::ProceedWithin { begin: 1, end: 13 });
        assert_eq!(noted.weight, 0);
        let claimed = caller(LATEST).range(RangeErrand::ClaimWrite, b"a", &long);
        assert_eq!(claimed.weight, 14 + 24);
        let version = caller(LATEST).range(
            RangeErrand::NoteRead,
            METADATA_VERSION,
            END_OF_METADATA_VERSION,
        );
        assert_eq!(version.answer, Answer::ProceedWithin { begin: 17, end: 18 });
    }
}
