use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, tuple};
use crustacean_runtime::{
    coded,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    witness::witnessed,
};

const STORED: &[u8] = b"\xff/globalConfig/k/";
const EVERY_NAME: &[u8] = b"\xff";
const NEVER_READ: i64 = -1;
const BEHIND_PAUSE: f64 = 0.25;
const FAILURE_PAUSE: f64 = 1.0;
const STAMP_BYTES: usize = 12;

#[derive(Clone, Debug, PartialEq)]
pub enum Setting {
    Text(Bytes),
    Integer(i64),
    Boolean(bool),
    Single(f32),
    Double(f64),
    Stamp([u8; STAMP_BYTES]),
}

impl Setting {
    pub fn parse(packed: &Bytes) -> Result<Self, Fault> {
        let elements =
            tuple::parsed(packed).ok_or_else(|| Fault::genuine(ErrorCode::INVALID_TUPLE_TYPE))?;
        let element = elements
            .first()
            .ok_or_else(|| Fault::genuine(ErrorCode::INVALID_TUPLE_INDEX))?;
        let setting = match element.as_ref() {
            [0x02, ..] => tuple::text(element).map(|text| Self::Text(text.into())),
            [0x0c..=0x1c, ..] => tuple::integer(element).map(Self::Integer),
            [0x20, ..] => tuple::single(element).map(Self::Single),
            [0x21, ..] => tuple::real(element).map(Self::Double),
            [0x26, ..] => Some(Self::Boolean(false)),
            [0x27, ..] => Some(Self::Boolean(true)),
            [0x33, stamp @ ..] => stamp.try_into().ok().map(Self::Stamp),
            _ => None,
        };
        setting.ok_or_else(|| Fault::violated("a setting is whole and has a known type"))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stored {
    pub key: Bytes,
    pub value: Bytes,
}

coded!(Stored { key, value });

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub version: i64,
    pub rows: Vec<Stored>,
}

coded!(Snapshot { version, rows });

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    Set { name: Bytes, value: Bytes },
    Clear(KeyRange),
    Unknown(u8),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub version: i64,
    pub changes: Vec<Change>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Patience {
    pub first: f64,
    pub growth: f64,
    pub longest: f64,
}

pub trait Cabinet: Host {
    fn patience(&self) -> Patience;
    fn connected(&self) -> Operation<()>;
    fn snapshot(&self, known: i64) -> Operation<Snapshot>;
    fn history(&self) -> Vec<Record>;
    fn renewed(&self) -> Operation<()>;
    fn tell(&self, name: &Bytes, setting: Option<&Setting>) -> Result<(), Fault>;
    fn doubt(&self, fault: Fault);
    fn complain(&self, fault: Fault);
    fn open(&self);
    fn announce(&self);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Unread,
    Open,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Standing {
    Behind,
    Current,
}

struct Retreat<'a, C: Cabinet> {
    cabinet: &'a C,
    delay: Cell<f64>,
    patience: Patience,
}

impl<'a, C: Cabinet> Retreat<'a, C> {
    fn new(cabinet: &'a C) -> Self {
        let patience = cabinet.patience();
        Self {
            cabinet,
            delay: Cell::new(patience.first),
            patience,
        }
    }

    fn pause(&self) -> Operation<()> {
        let delay = self.delay.get();
        let longer = delay * self.patience.growth;
        self.delay.set(longer.min(self.patience.longest));
        pause(self.cabinet, delay * self.cabinet.uniform())
    }
}

fn pause(host: &impl Host, seconds: f64) -> Operation<()> {
    host.pause(seconds, Priority::DEFAULT_DELAY)
}

async fn relieved(
    relief: impl Fn(Fault) -> Operation<()>,
    work: impl Future<Output = Result<Standing, Fault>>,
) -> Result<Standing, Fault> {
    let relieving = Cell::new(None);
    let outcome = witnessed(|fault| relieving.set(Some(relief(fault))), work).await;
    match relieving.take() {
        Some(relieving) => relieving.await.map(|()| Standing::Behind),
        None => outcome,
    }
}

pub struct Settings {
    values: RefCell<BTreeMap<Bytes, Setting>>,
    version: Cell<i64>,
    stage: Cell<Stage>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            values: RefCell::default(),
            version: Cell::new(0),
            stage: Cell::new(Stage::Unread),
        }
    }
}

impl Settings {
    pub fn find(&self, name: &[u8]) -> Option<Setting> {
        self.values.borrow().get(name).cloned()
    }

    pub fn within(&self, range: &KeyRange) -> Vec<(Bytes, Setting)> {
        let values = self.values.borrow();
        let within = values.iter().filter(|(name, _)| range.contains(name));
        within
            .map(|(name, setting)| (name.clone(), setting.clone()))
            .collect()
    }

    fn insert(&self, cabinet: &impl Cabinet, name: &Bytes, value: &Bytes) -> Result<(), Fault> {
        self.values.borrow_mut().remove(name);
        let told = Setting::parse(value).and_then(|setting| {
            let shown = setting.clone();
            self.values.borrow_mut().insert(name.clone(), setting);
            cabinet.tell(name, Some(&shown))
        });
        match told {
            Err(fault) if fault.code != ErrorCode::UNKNOWN_ERROR => {
                cabinet.doubt(fault);
                Ok(())
            }
            told => told,
        }
    }

    fn erase(&self, cabinet: &impl Cabinet, range: &KeyRange) -> Result<(), Fault> {
        let erased = self.within(range).into_iter();
        erased.map(|(name, _)| name).try_for_each(|name| {
            cabinet.tell(&name, None)?;
            self.values.borrow_mut().remove(&name);
            Ok(())
        })
    }

    async fn read(
        &self,
        cabinet: &impl Cabinet,
        known: i64,
        latest: i64,
    ) -> Result<Standing, Fault> {
        let snapshot = cabinet.snapshot(known).await?;
        snapshot.rows.iter().try_for_each(|row| {
            let name = row.key.strip_prefix(STORED).ok_or_else(|| {
                Fault::violated("a stored setting's key starts with the settings' prefix")
            })?;
            self.insert(cabinet, &row.key.slice_ref(name), &row.value)
        })?;
        let is_current = snapshot.version >= latest || latest == i64::MAX;
        match is_current {
            true => {
                self.version.set(snapshot.version);
                Ok(Standing::Current)
            }
            false => pause(cabinet, BEHIND_PAUSE)
                .await
                .map(|()| Standing::Behind),
        }
    }

    async fn refresh(&self, cabinet: &impl Cabinet, known: i64, latest: i64) -> Result<(), Fault> {
        let every = KeyRange::new(Bytes::new(), Bytes::from_static(EVERY_NAME));
        self.erase(cabinet, &every.map_err(Fault::genuine)?)?;
        let retreat = Retreat::new(cabinet);
        let mut standing = Standing::Behind;
        while standing == Standing::Behind {
            let reading = self.read(cabinet, known, latest);
            standing = relieved(|_| retreat.pause(), reading).await?;
        }
        Ok(())
    }

    fn replay(&self, cabinet: &impl Cabinet, record: &Record) -> Result<(), Fault> {
        record.changes.iter().try_for_each(|change| match change {
            Change::Set { name, value } => self.insert(cabinet, name, value),
            Change::Clear(range) => self.erase(cabinet, range),
            Change::Unknown(_) => Err(Fault::violated("a setting is only set or cleared")),
        })?;
        self.version.set(record.version);
        Ok(())
    }

    async fn catch_up(&self, cabinet: &impl Cabinet) -> Result<Standing, Fault> {
        let history = cabinet.history();
        let version = self.version.get();
        let standing = match (history.first(), history.last()) {
            (Some(first), Some(last)) if version < first.version => {
                self.refresh(cabinet, version, last.version).await?;
                let renewed = cabinet.history();
                let has_changes = renewed
                    .first()
                    .is_some_and(|first| first.version != i64::MAX);
                match has_changes {
                    true => Standing::Behind,
                    false => Standing::Current,
                }
            }
            _ => {
                let newer = |record: &&Record| record.version > self.version.get();
                history
                    .iter()
                    .filter(newer)
                    .try_for_each(|record| self.replay(cabinet, record))?;
                Standing::Current
            }
        };
        if standing == Standing::Current && !history.is_empty() {
            cabinet.announce();
        }
        Ok(standing)
    }

    async fn serve(&self, cabinet: &impl Cabinet) -> Result<Standing, Fault> {
        if self.stage.get() == Stage::Unread {
            cabinet.connected().await?;
            self.refresh(cabinet, NEVER_READ, 0).await?;
            self.stage.set(Stage::Open);
            cabinet.open();
        }
        loop {
            pause(cabinet, 0.0).await?;
            if self.catch_up(cabinet).await? == Standing::Current {
                pause(cabinet, 0.0).await?;
                cabinet.renewed().await?;
            }
        }
    }

    pub async fn follow(self: Rc<Self>, cabinet: impl Cabinet) -> Result<(), Fault> {
        let relief = |fault: Fault| {
            if fault != Fault::CANCELLED {
                cabinet.complain(fault);
            }
            pause(&cabinet, FAILURE_PAUSE)
        };
        loop {
            relieved(relief, self.serve(&cabinet)).await?;
        }
    }
}
