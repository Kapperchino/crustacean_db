use std::{collections::BTreeSet, ffi::CStr, fmt};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_encryption::json::Json;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};

use crate::trace::unsigned;

const FAILED: Fault = Fault::genuine(ErrorCode(2300));
const LAYERS: &str = "cluster.layers";
const LOCKED: &str = "database_lock_state.locked";
const SOURCE_LAYER: &str = "dr_backup";
const COPY_LAYER: &str = "dr_backup_dest";
const REPORTED_COPY_LAYER: &str = "dr_back_dest";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lock {
    Locked,
    Unlocked,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Misread {
    Missing,
    Other {
        wanted: &'static str,
        found: &'static str,
    },
}

impl fmt::Display for Misread {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => formatter.write_str("JSON path doesn't exist"),
            Self::Other { wanted, found } => {
                write!(formatter, "get_value< {wanted} > called on {found} Value")
            }
        }
    }
}

impl Misread {
    fn wanting(wanted: &'static str, found: &Json) -> Self {
        let found = match found {
            Json::Object(_) => "Object",
            Json::Array(_) => "Array",
            Json::Text(_) => "string",
            Json::Boolean(_) => "boolean",
            Json::Integer(_) => "integer",
            Json::Real(_) => "real",
            Json::Null => "null",
        };
        Self::Other { wanted, found }
    }
}

fn step<'a>(value: &'a Json, name: &str) -> Result<Option<&'a Json>, Misread> {
    match value {
        Json::Object(_) => Ok(value.member(name)),
        other => Err(Misread::wanting("Object", other)),
    }
}

fn found<'a>(root: &'a Json, path: &str) -> Result<Option<&'a Json>, Misread> {
    path.split('.').try_fold(Some(root), |value, name| {
        value.map_or(Ok(None), |value| step(value, name))
    })
}

fn object(value: &Json) -> Result<&Json, Misread> {
    match value {
        Json::Object(_) => Ok(value),
        other => Err(Misread::wanting("Object", other)),
    }
}

fn names(value: &Json) -> Vec<&[u8]> {
    match value {
        Json::Object(members) => members.iter().map(|member| &member.name[..]).collect(),
        _ => Vec::new(),
    }
}

fn section<'a>(status: &'a Json, path: &str) -> Result<Option<&'a Json>, Misread> {
    let layers = found(status, LAYERS)?.map(object).transpose()?;
    let section = layers.and_then(|layers| found(layers, path).ok().flatten());
    Ok(section.filter(|section| object(section).is_ok()))
}

pub struct Sites<'a, H> {
    pub host: &'a H,
    pub source: &'a Json,
    pub copy: &'a Json,
    pub tag: &'a Bytes,
}

impl<H: Host> Sites<'_, H> {
    pub fn compare(&self) -> Result<(), Fault> {
        match self.lock_of(self.source)? {
            Lock::Unlocked => {}
            Lock::Locked => self.refuse(warning(c"DBA_AtomicSwitchOverSrcLocked"))?,
        }
        match self.lock_of(self.copy)? {
            Lock::Locked => {}
            Lock::Unlocked => self.refuse(warning(c"DBA_AtomicSwitchOverDestUnlocked"))?,
        }
        let sent = self.stream_of(self.source, SOURCE_LAYER)?;
        match sent == self.stream_of(self.copy, COPY_LAYER)? {
            true => {}
            false => self.refuse_streams()?,
        }
        let agents = self.agents_of(self.source, COPY_LAYER)?;
        match agents.is_disjoint(&self.agents_of(self.copy, SOURCE_LAYER)?) {
            false => Ok(()),
            true => self.refuse(warning(c"DBA_SwitchOverPossibleDRAgentsIncorrectSetup")),
        }
    }

    fn refuse(&self, event: Event) -> Result<(), Fault> {
        self.host.report(event);
        Err(FAILED)
    }

    fn refuse_streams(&self) -> Result<(), Fault> {
        let sent = self.stream_of(self.source, SOURCE_LAYER)?;
        let received = self.stream_of(self.copy, REPORTED_COPY_LAYER).ok();
        let event = warning(c"DBA_AtomicSwitchOverMutationIdMismatch")
            .detail(c"SourceMutationId", shown(&sent));
        self.refuse(match received {
            Some(received) => event.detail(c"DestMutationId", shown(&received)),
            None => event,
        })
    }

    fn read<T>(&self, kind: &'static CStr, read: Result<T, Misread>) -> Result<T, Fault> {
        read.map_err(|misread| {
            self.host
                .report(warning(kind).detail(c"Error", misread.to_string()));
            FAILED
        })
    }

    fn lock_of(&self, status: &Json) -> Result<Lock, Fault> {
        let lock = || {
            let cluster = found(status, "cluster")?.ok_or(Misread::Missing)?;
            let locked = found(object(cluster)?, LOCKED)?.ok_or(Misread::Missing)?;
            match locked {
                Json::Boolean(true) => Ok(Lock::Locked),
                Json::Boolean(false) => Ok(Lock::Unlocked),
                other => Err(Misread::wanting("boolean", other)),
            }
        };
        self.read(c"DBA_GetLockedStatusFail", lock())
    }

    fn agents_of<'a>(&self, status: &'a Json, layer: &str) -> Result<BTreeSet<&'a [u8]>, Fault> {
        let instances = section(status, &format!("{layer}.instances"));
        let instances = self.read(c"DBA_GetDRAgentsIdsFail", instances)?;
        Ok(instances.into_iter().flat_map(names).collect())
    }

    fn stream_of(&self, status: &Json, layer: &str) -> Result<Vec<u8>, Fault> {
        let stream = || {
            let tags = section(status, &format!("{layer}.tags"))?;
            let tag = tags.and_then(|tags| named(tags, self.tag));
            tag.map(|tag| {
                match found(object(tag)?, "mutation_stream_id")?.ok_or(Misread::Missing)? {
                    Json::Text(stream) => Ok(stream.clone()),
                    other => Err(Misread::wanting("string", other)),
                }
            })
            .transpose()
        };
        let stream = self.read(c"DBA_GetDRMutationStreamIdFail", stream())?;
        stream.ok_or_else(|| {
            self.host.report(
                warning(c"DBA_TagNotPresentInStatus")
                    .detail(c"Tag", self.tag)
                    .detail(c"Context", layer.to_string()),
            );
            FAILED
        })
    }
}

fn named<'a>(value: &'a Json, name: &[u8]) -> Option<&'a Json> {
    match value {
        Json::Object(members) => members
            .iter()
            .find(|member| member.name == name)
            .map(|member| &member.value),
        _ => None,
    }
}

fn shown(stream: &[u8]) -> String {
    String::from_utf8_lossy(stream).into_owned()
}

fn warning(kind: &'static CStr) -> Event {
    unsigned(Severity::Warning, kind)
}
