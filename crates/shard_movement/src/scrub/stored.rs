use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::fault::Fault;
use crustacean_wire::{
    greeting::ProtocolVersion,
    packet::{decode, encode},
    table,
    uid::Uid,
};

use crate::{
    database::Transaction,
    identity::Id,
    scrub::{
        record::{Engine, Kind, Phase, Record},
        subject::Subject,
    },
    wire::Reader,
};

const STAMP: usize = size_of::<u64>();

table!(StoreType => { number: u32 });

table!(Stored = 13804340 => {
    id: Uid,
    server: Uid,
    keys: KeyRange,
    kind: u8,
    phase: u8,
    error: Bytes,
    owner: Uid,
    engine: StoreType,
});

impl From<Id> for Uid {
    fn from(Id([first, second]): Id) -> Self {
        Self { first, second }
    }
}

impl From<Uid> for Id {
    fn from(Uid { first, second }: Uid) -> Self {
        Self([first, second])
    }
}

fn numbered(phase: Phase) -> u8 {
    i32::from(phase) as u8
}

impl From<&Record> for Stored {
    fn from(record: &Record) -> Self {
        Self {
            id: record.id.into(),
            server: Id::NONE.into(),
            keys: record.keys.clone(),
            kind: record.kind as u8,
            phase: numbered(record.phase),
            error: Bytes::new(),
            owner: record.owner.into(),
            engine: StoreType {
                number: record.engine.0 as u32,
            },
        }
    }
}

impl TryFrom<&Stored> for Record {
    type Error = Fault;

    fn try_from(stored: &Stored) -> Result<Self, Fault> {
        let Subject { kind, id } = stored.subject()?;
        Ok(Self {
            id,
            owner: stored.owner(),
            keys: stored.keys.clone(),
            kind,
            engine: Engine(stored.engine.number as i32),
            phase: stored.phase(),
        })
    }
}

impl Stored {
    pub fn decoded(value: &Bytes) -> Result<Self, Fault> {
        Reader::new(value).release()?;
        decode(value.slice(STAMP..)).map_err(|_| Fault::violated("a stored audit is readable"))
    }

    pub fn encoded(&self, release: ProtocolVersion) -> Bytes {
        let stamp = release.0.to_le_bytes();
        [&stamp, encode(self).written()].concat().into()
    }

    pub fn subject(&self) -> Result<Subject, Fault> {
        let kind = Kind::try_from(i32::from(self.kind)).map_err(Fault::genuine)?;
        Ok(Subject {
            kind,
            id: self.id(),
        })
    }

    pub fn id(&self) -> Id {
        self.id.into()
    }

    pub fn owner(&self) -> Id {
        self.owner.into()
    }

    pub fn phase(&self) -> Phase {
        i32::from(self.phase).into()
    }

    pub fn is_finished(&self) -> bool {
        matches!(self.phase(), Phase::Complete | Phase::Failed)
    }

    pub fn become_phase(self, phase: Phase) -> Self {
        Self {
            phase: numbered(phase),
            ..self
        }
    }

    pub fn owned_by(self, owner: Id) -> Self {
        Self {
            owner: owner.into(),
            ..self
        }
    }

    pub fn discard(&self, transaction: &impl Transaction) -> Result<(), Fault> {
        let subject = self.subject()?;
        transaction.clear(&KeyRange::single(subject.key()));
        if self.phase() == Phase::Failed {
            transaction.clear(&subject.all_progress());
        }
        Ok(())
    }
}

pub fn surplus(records: &[Stored], kept: i32) -> impl Iterator<Item = &Stored> {
    let finished = records.iter().filter(|stored| stored.is_finished());
    let surplus = finished.clone().count().saturating_sub(kept as usize);
    finished.take(surplus)
}
