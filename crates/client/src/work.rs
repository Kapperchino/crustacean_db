use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode, key::KeyRange, mutation::Operation, protocol::Direction, range_map::RangeMap,
    system::METADATA_VERSION, version::Version,
};
use tokio::sync::watch;

use crate::{
    attempt::{ConflictKind, Isolation},
    dialect::{ConflictBounds, Dialect, SizeAccounting, SpecialKeySupport},
    fate::Fate,
    options::{
        CommitProtection, Lifetime, Options, OwnWrites, Setting, SpecialWrites, WriteTracking,
    },
    overlay::{Lookup, Overlay},
    special::{SpecialWrite, Trace},
    tenant::{Space, TenantEdit},
    write::{Admission, Write, operation_size, range_size, shortened},
};

const MAX_TAGS: usize = 5;
const MAX_TAG_LENGTH: usize = 255;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Touch {
    #[default]
    Untouched,
    Touched,
}

#[derive(Clone, Default)]
pub struct Footprint(RangeMap<Touch, ()>);

impl Footprint {
    fn with(&self, range: &KeyRange) -> Self {
        Self(self.0.assign(range, Touch::Touched))
    }

    pub fn ranges(&self) -> Vec<KeyRange> {
        self.0
            .segments(&KeyRange::everything())
            .filter(|segment| segment.value == Touch::Touched)
            .map(|segment| segment.range)
            .collect()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Signal {
    Quiet,
    Overwritten(Option<Bytes>),
    Touched,
    Armed(Version),
    Failed(ErrorCode),
}

struct Watch {
    key: Bytes,
    signal: watch::Sender<Signal>,
}

impl Watch {
    fn raise(&self, signal: Signal) {
        self.signal.send_if_modified(|current| {
            let quiet = matches!(current, Signal::Quiet | Signal::Overwritten(_));
            if quiet {
                *current = signal;
            }
            quiet
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Open,
    Spent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Usage {
    Fresh,
    Used,
}

pub struct Baseline {
    pub options: Options,
    pub invalid: Option<ErrorCode>,
}

pub struct Changes {
    pub operations: Vec<Operation>,
    pub edits: Vec<TenantEdit>,
    pub reads: Vec<KeyRange>,
    pub writes: Vec<KeyRange>,
}

pub enum Draft {
    ReadOnly,
    Changes(Changes),
}

pub struct Work {
    options: Options,
    carried: Vec<Setting>,
    stage: Stage,
    usage: Usage,
    invalid: Option<ErrorCode>,
    doomed: Option<ErrorCode>,
    tags: Vec<Bytes>,
    log_identifier: Option<Bytes>,
    overlay: Overlay,
    edits: Vec<TenantEdit>,
    trace: Trace,
    reads: Footprint,
    writes: Footprint,
    size: usize,
    watches: Vec<Watch>,
}

impl Work {
    pub fn new(baseline: Baseline, carried: Vec<Setting>) -> Self {
        Self {
            options: carried.iter().fold(baseline.options, Options::with),
            carried,
            stage: Stage::Open,
            usage: Usage::Fresh,
            invalid: baseline.invalid,
            doomed: None,
            tags: Vec::new(),
            log_identifier: None,
            overlay: Overlay::default(),
            edits: Vec::new(),
            trace: Trace::random(),
            reads: Footprint::default(),
            writes: Footprint::default(),
            size: 0,
            watches: Vec::new(),
        }
    }

    pub fn options(&self) -> &Options {
        &self.options
    }

    pub fn carried(&self) -> &[Setting] {
        &self.carried
    }

    pub fn trace(&self) -> Trace {
        self.trace
    }

    pub fn size(&self) -> usize {
        self.size
    }

    pub fn reads(&self) -> &Footprint {
        &self.reads
    }

    pub fn writes(&self) -> &Footprint {
        &self.writes
    }

    pub fn defer(&mut self, outcome: Result<(), ErrorCode>) {
        self.invalid = self.invalid.or(outcome.err());
    }

    pub fn doom(&mut self, error: ErrorCode) {
        self.doomed = self.doomed.or(Some(error));
    }

    pub fn valid(&self) -> Result<(), ErrorCode> {
        self.invalid.map_or(Ok(()), Err)
    }

    pub fn reserve(&self, fate: &Fate) -> Result<(), ErrorCode> {
        self.valid()?;
        match (self.stage, self.options.commit_protection) {
            (Stage::Open, _) => Ok(()),
            (Stage::Spent, CommitProtection::Disabled) => Err(ErrorCode::USED_DURING_COMMIT),
            (Stage::Spent, CommitProtection::Enabled) => {
                fate.seal(ErrorCode::USED_DURING_COMMIT);
                Err(ErrorCode::USED_DURING_COMMIT)
            }
        }
    }

    pub fn admit(&self, fate: &Fate) -> Result<(), ErrorCode> {
        self.reserve(fate)?;
        fate.verdict()
    }

    pub fn read(&mut self, isolation: Isolation) -> Overlay {
        self.usage = Usage::Used;
        match self.options.visible_writes(isolation) {
            OwnWrites::Visible => self.overlay.clone(),
            OwnWrites::Hidden => Overlay::default(),
        }
    }

    pub fn begin_commit(&mut self, fate: &Fate) -> Result<(), ErrorCode> {
        self.admit(fate)?;
        self.stage = Stage::Spent;
        Ok(())
    }

    pub fn configure(&mut self, setting: &Setting, space: &Space) -> Result<(), ErrorCode> {
        self.valid()?;
        match (setting, space, self.usage) {
            (Setting::OwnWritesHidden, _, Usage::Used) => Err(ErrorCode::CLIENT_INVALID_OPERATION),
            (
                Setting::SystemKeys(_) | Setting::RawAccess | Setting::ProvisionalProxies,
                Space::Tenant(_),
                _,
            ) => Err(ErrorCode::INVALID_OPTION),
            (Setting::Tag(tag), _, _) => self.tag(tag),
            (Setting::LogIdentifier(identifier), _, _) => self.identify(identifier),
            (Setting::LogTransaction, _, _) => self
                .log_identifier
                .is_some()
                .then_some(())
                .ok_or(ErrorCode::CLIENT_INVALID_OPERATION),
            _ => Ok(()),
        }?;
        self.options = self.options.with(setting);
        match setting.lifetime() {
            Lifetime::Attempt => (),
            Lifetime::Transaction => setting.clone().supersede(&mut self.carried),
        }
        Ok(())
    }

    fn tag(&mut self, tag: &Bytes) -> Result<(), ErrorCode> {
        (tag.len() <= MAX_TAG_LENGTH)
            .then_some(())
            .ok_or(ErrorCode::TAG_TOO_LONG)?;
        (self.tags.len() < MAX_TAGS)
            .then_some(())
            .ok_or(ErrorCode::TOO_MANY_TAGS)?;
        self.tags.retain(|existing| existing != tag);
        self.tags.push(tag.clone());
        Ok(())
    }

    fn identify(&mut self, identifier: &Bytes) -> Result<(), ErrorCode> {
        (self.log_identifier.get_or_insert(identifier.clone()) == identifier)
            .then_some(())
            .ok_or(ErrorCode::CLIENT_INVALID_OPERATION)
    }

    pub fn write(
        &mut self,
        write: Write,
        floor: Version,
        space: &Space,
        dialect: &Dialect,
        fate: &Fate,
    ) -> Result<(), ErrorCode> {
        self.valid()?;
        match (dialect.special_keys, SpecialWrite::is_requested_by(&write)) {
            (SpecialKeySupport::Writable, true) => self.write_special(write, space),
            _ => {
                self.reserve(fate)?;
                self.write_plain(write, floor)
            }
        }
    }

    fn write_special(&mut self, write: Write, space: &Space) -> Result<(), ErrorCode> {
        match self.options.special_writes {
            SpecialWrites::Disabled => Err(ErrorCode::SPECIAL_KEYS_WRITE_DISABLED),
            SpecialWrites::Enabled => match (SpecialWrite::try_from(write)?, space, self.size) {
                (_, Space::Tenant(_), _) => Err(ErrorCode::ILLEGAL_TENANT_ACCESS),
                (SpecialWrite::Tenant(edit), _, _) => {
                    self.edits.push(edit);
                    Ok(())
                }
                (SpecialWrite::TransactionId(id), _, 0) => {
                    self.trace = self.trace.identified_by(&id)?;
                    Ok(())
                }
                (SpecialWrite::TracingToken(token), _, 0) => {
                    match self.trace.tracked_by(&token) {
                        Ok(trace) => self.trace = trace,
                        Err(error) => self.doom(error),
                    }
                    Ok(())
                }
                (SpecialWrite::TransactionId(_) | SpecialWrite::TracingToken(_), _, _) => {
                    self.doom(ErrorCode::SPECIAL_KEYS_API_FAILURE);
                    Ok(())
                }
                (SpecialWrite::Ignored, _, _) => Ok(()),
            },
        }
    }

    fn write_plain(&mut self, write: Write, floor: Version) -> Result<(), ErrorCode> {
        let tracking = std::mem::replace(&mut self.options.tracking, WriteTracking::Conflicting);
        match write.admit(&self.options)? {
            Admission::Ignore => Ok(()),
            Admission::Apply(write) => {
                self.overlay = self.overlay.write(&write, floor)?;
                self.usage = Usage::Used;
                self.size += write.size(tracking);
                let touched = write.conflict();
                self.writes = match (&touched, tracking) {
                    (Some(range), WriteTracking::Conflicting) => self.writes.with(range),
                    _ => self.writes.clone(),
                };
                touched.iter().for_each(|range| self.disturb(range, &write));
                Ok(())
            }
        }
    }

    fn disturb(&self, range: &KeyRange, write: &Write) {
        self.watches
            .iter()
            .filter(|watch| range.contains(&watch.key))
            .for_each(|watch| {
                watch.raise(match (write, self.overlay.lookup(&watch.key)) {
                    (Write::Atomic { .. }, _) => Signal::Touched,
                    (_, Lookup::Known(value)) => Signal::Overwritten(value),
                    _ => Signal::Touched,
                });
            });
    }

    pub fn add_conflict(
        &mut self,
        kind: ConflictKind,
        range: &KeyRange,
        dialect: &Dialect,
        fate: &Fate,
    ) -> Result<(), ErrorCode> {
        self.reserve(fate)?;
        match (dialect.conflict_bounds, kind) {
            (ConflictBounds::Unchecked, _) => Ok(()),
            (ConflictBounds::Checked, ConflictKind::Read)
                if *range == KeyRange::single(Bytes::from_static(METADATA_VERSION)) =>
            {
                Ok(())
            }
            (ConflictBounds::Checked, ConflictKind::Read) => {
                self.options.may_read_up_to(range.end())
            }
            (ConflictBounds::Checked, ConflictKind::Write) => {
                self.options.may_write_up_to(range.end())
            }
        }?;
        let range = shortened(range)?;
        match (kind, range.is_empty()) {
            (_, true) => (),
            (ConflictKind::Read, false) => {
                let overlay = self.overlay.clone();
                self.depend(&range, &overlay);
            }
            (ConflictKind::Write, false) => {
                self.size += range_size(&range);
                self.writes = self.writes.with(&range);
            }
        }
        Ok(())
    }

    pub fn depend(&mut self, examined: &KeyRange, overlay: &Overlay) {
        let dependencies = match self.options.reads {
            OwnWrites::Visible => overlay
                .database_dependencies(examined, Direction::Forward)
                .collect(),
            OwnWrites::Hidden => vec![examined.clone()],
        };
        self.size += match self.options.reads {
            OwnWrites::Visible => dependencies.len() * range_size(examined),
            OwnWrites::Hidden => 0,
        };
        self.reads = dependencies
            .iter()
            .fold(self.reads.clone(), |reads, range| reads.with(range));
    }

    pub fn depend_on_system(&mut self, range: &KeyRange) {
        self.reads = self.reads.with(range);
    }

    pub fn watch(&mut self, key: Bytes) -> watch::Receiver<Signal> {
        let (signal, changes) = watch::channel(Signal::Quiet);
        self.watches.push(Watch { key, signal });
        changes
    }

    pub fn release_watches(&mut self, signal: &Signal) {
        std::mem::take(&mut self.watches)
            .iter()
            .for_each(|watch| watch.raise(signal.clone()));
    }

    pub fn draft(&self, dialect: &Dialect) -> Result<Draft, ErrorCode> {
        self.doomed.map_or(Ok(()), Err)?;
        let changes = Changes {
            operations: self.overlay.operations(),
            edits: self.edits.clone(),
            reads: self.reads.ranges(),
            writes: self.writes.ranges(),
        };
        match changes.is_empty() {
            true => Ok(Draft::ReadOnly),
            false => {
                self.options
                    .size_limit
                    .check(changes.size(dialect.size_accounting))?;
                Ok(Draft::Changes(changes))
            }
        }
    }
}

impl Changes {
    fn is_empty(&self) -> bool {
        self.operations.is_empty() && self.edits.is_empty() && self.writes.is_empty()
    }

    fn size(&self, accounting: SizeAccounting) -> usize {
        let mutations: usize = self.operations.iter().map(operation_size).sum();
        let conflicts: usize = self.reads.iter().chain(&self.writes).map(range_size).sum();
        match accounting {
            SizeAccounting::Mutations => mutations,
            SizeAccounting::MutationsAndConflicts => mutations + conflicts,
        }
    }
}
