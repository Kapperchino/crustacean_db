use std::iter::from_fn;

use bytes::Bytes;
use crustacean_core::tag::{Locality, Tag};
use crustacean_runtime::fault::Fault;

use crate::{
    identity::Id,
    keyspace::{SERVER_TAGS, owner_in},
    region_map::Boundary,
    wire::{
        LOCATED_PLACEMENT, PLAIN_PLACEMENT, Reader, SERVER_TAG, TAG_LOCALITY, TAGGED_PLACEMENT,
        Writer,
    },
};

const OLD_INVALID_TAG: i16 = -100;
const OLD_STATE_TAG: i16 = -1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Naming {
    Servers,
    Tags,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Badge {
    pub server: Id,
    pub tag: Tag,
}

impl TryFrom<&Boundary> for Badge {
    type Error = Fault;

    fn try_from(row: &Boundary) -> Result<Self, Self::Error> {
        Ok(Self {
            server: owner_in(SERVER_TAGS, &row.key),
            tag: decode_tag(&row.value)?,
        })
    }
}

pub fn encode_tag(tag: Tag) -> Bytes {
    Writer::new(SERVER_TAG).tag(tag).finish()
}

pub fn decode_tag(value: &Bytes) -> Result<Tag, Fault> {
    let mut reader = Reader::new(value);
    let tag = match reader.release()? {
        TAG_LOCALITY.. => reader.tag(),
        _ => match reader.short() {
            OLD_INVALID_TAG => Tag::INVALID,
            OLD_STATE_TAG => Tag::TRANSACTION_STATE,
            id => Tag {
                locality: Locality::UPGRADED,
                id: u16::try_from(id).expect("old tags are not negative"),
            },
        },
    };
    Ok(tag)
}

#[derive(Clone)]
pub struct TagBook {
    naming: Naming,
    badges: Result<Vec<Badge>, Fault>,
}

impl TagBook {
    pub fn new(naming: Naming, rows: &[Boundary]) -> Self {
        Self {
            naming,
            badges: rows.iter().map(Badge::try_from).collect(),
        }
    }

    fn badges(&self) -> Result<&[Badge], Fault> {
        self.badges.as_deref().map_err(|fault| *fault)
    }

    fn servers(&self, tags: &[Tag]) -> Result<Vec<Id>, Fault> {
        let wearers = self
            .badges()?
            .iter()
            .filter(|badge| tags.contains(&badge.tag));
        let mut servers: Vec<Id> = wearers.map(|badge| badge.server).collect();
        assert_eq!(servers.len(), tags.len(), "every tag belongs to a server");
        servers.sort_unstable();
        Ok(servers)
    }

    fn tags(&self, servers: &[Id]) -> Result<Option<Vec<Tag>>, Fault> {
        let badges = self.badges()?.iter();
        let tags: Vec<Tag> = badges
            .filter(|badge| servers.contains(&badge.server))
            .map(|badge| badge.tag)
            .collect();
        let current = tags.iter().all(|tag| tag.locality != Locality::UPGRADED);
        Ok((current && tags.len() == servers.len()).then_some(tags))
    }

    pub fn encode(&self, sources: &[Id], destinations: &[Id]) -> Result<Bytes, Fault> {
        let tagged = match self.naming {
            Naming::Servers => None,
            Naming::Tags => self.tags(sources)?.zip(self.tags(destinations)?),
        };
        let placement = match tagged {
            Some((sources, destinations)) => Writer::new(TAGGED_PLACEMENT)
                .tags(&sources)
                .tags(&destinations)
                .finish(),
            None => Writer::new(PLAIN_PLACEMENT)
                .ids(sources)
                .ids(destinations)
                .finish(),
        };
        Ok(placement)
    }

    pub fn decode(&self, value: &Bytes) -> Result<Placement, Fault> {
        match value.is_empty() {
            true => Ok(Placement::default()),
            false => self.read(Reader::new(value)),
        }
    }

    fn read(&self, mut reader: Reader<'_>) -> Result<Placement, Fault> {
        let placement = match reader.release()? {
            LOCATED_PLACEMENT.. => Placement::located(reader),
            TAGGED_PLACEMENT.. => {
                let (sources, destinations) = (reader.tags(), reader.tags());
                Placement::anonymous(self.servers(&sources)?, self.servers(&destinations)?)
            }
            _ => {
                let sources = reader.ids();
                Placement::anonymous(sources, reader.ids())
            }
        };
        Ok(placement)
    }
}

fn mover_of(servers: &[Id]) -> Id {
    match servers {
        [] => Id::NONE,
        _ => Id::ANONYMOUS_MOVE,
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Placement {
    pub sources: Vec<Id>,
    pub destinations: Vec<Id>,
    pub source_move: Id,
    pub destination_move: Id,
}

impl Placement {
    pub fn anonymous(sources: Vec<Id>, destinations: Vec<Id>) -> Self {
        Self {
            source_move: mover_of(&sources),
            destination_move: mover_of(&destinations),
            sources,
            destinations,
        }
    }

    pub fn settled(sources: Vec<Id>, source_move: Id) -> Self {
        Self {
            sources,
            source_move,
            ..Self::default()
        }
    }

    fn located(mut reader: Reader<'_>) -> Self {
        let (sources, destinations, source_move) = (reader.ids(), reader.ids(), reader.id());
        let destination_move = match destinations.is_empty() && reader.is_empty() {
            true => Id::NONE,
            false => reader.id(),
        };
        assert!(reader.is_empty(), "nothing follows a placement");
        Self {
            sources,
            destinations,
            source_move,
            destination_move,
        }
    }

    pub fn encode_located(&self) -> Bytes {
        let written = Writer::new(LOCATED_PLACEMENT)
            .ids(&self.sources)
            .ids(&self.destinations)
            .id(self.source_move);
        match self.destinations.is_empty() {
            true => {
                assert!(
                    self.destination_move.is_none(),
                    "a settled range has no move"
                );
                written.finish()
            }
            false => written.id(self.destination_move).finish(),
        }
    }

    pub fn servers(&self) -> Vec<Id> {
        let mut sources = self.sources.iter().copied().peekable();
        let mut destinations = self.destinations.iter().copied().peekable();
        from_fn(|| match (sources.peek(), destinations.peek()) {
            (Some(source), Some(destination)) if destination < source => destinations.next(),
            (Some(_), _) => sources.next(),
            (None, _) => destinations.next(),
        })
        .collect()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Holding {
    Nothing,
    Assigned,
    Empty,
    Located(Id),
}

impl Holding {
    pub fn for_move(mover: Id) -> Self {
        match mover.is_none() {
            true => Self::Nothing,
            false => Self::Located(mover),
        }
    }

    pub fn encode(self) -> Bytes {
        match self {
            Self::Nothing => Bytes::new(),
            Self::Assigned => Bytes::from_static(b"1"),
            Self::Empty => Bytes::from_static(b"3"),
            Self::Located(mover) => Writer::new(LOCATED_PLACEMENT).id(mover).finish(),
        }
    }

    pub fn decode(value: &Bytes) -> Result<Self, Fault> {
        let holding = match value.as_ref() {
            b"" => Self::Nothing,
            b"1" => Self::Assigned,
            b"3" => Self::Empty,
            located => {
                let mut reader = Reader::new(located);
                assert!(reader.release()? >= LOCATED_PLACEMENT);
                Self::Located(reader.id())
            }
        };
        Ok(holding)
    }

    pub fn mover(self) -> Id {
        match self {
            Self::Located(mover) => mover,
            Self::Nothing | Self::Assigned | Self::Empty => Id::NONE,
        }
    }

    pub fn is_assigned(self) -> bool {
        !matches!(self, Self::Nothing | Self::Located(Id([_, 0])))
    }
}
