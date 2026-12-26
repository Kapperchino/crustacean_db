use std::{ffi::c_void, rc::Rc};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_exported::exported;
use crustacean_native_client::settings::{
    Cabinet, Change, Patience, Record, Setting, Settings, Snapshot,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Items, Span, collected},
    message::asked,
};

type RawConfig = c_void;
type RawInformation = c_void;

const SET: u8 = 0;
const CLEAR: u8 = 1;

#[repr(i32)]
enum Kind {
    Nothing,
    Text,
    Integer,
    Boolean,
    Single,
    Double,
    Stamp,
}

#[repr(C)]
pub struct RawSetting {
    text: Items<u8>,
    integer: i64,
    real: f64,
    kind: Kind,
}

impl RawSetting {
    const NOTHING: Self = Self {
        text: Items::NONE,
        integer: 0,
        real: 0.0,
        kind: Kind::Nothing,
    };
}

impl From<&Setting> for RawSetting {
    fn from(setting: &Setting) -> Self {
        match setting {
            Setting::Text(text) => Self {
                text: Items::from(text.as_ref()),
                kind: Kind::Text,
                ..Self::NOTHING
            },
            Setting::Integer(integer) => Self {
                integer: *integer,
                kind: Kind::Integer,
                ..Self::NOTHING
            },
            Setting::Boolean(flag) => Self {
                integer: i64::from(*flag),
                kind: Kind::Boolean,
                ..Self::NOTHING
            },
            Setting::Single(real) => Self {
                real: f64::from(*real),
                kind: Kind::Single,
                ..Self::NOTHING
            },
            Setting::Double(real) => Self {
                real: *real,
                kind: Kind::Double,
                ..Self::NOTHING
            },
            Setting::Stamp(stamp) => Self {
                text: Items::from(stamp.as_slice()),
                kind: Kind::Stamp,
                ..Self::NOTHING
            },
        }
    }
}

#[repr(C)]
pub struct RawNamed {
    name: Items<u8>,
    setting: RawSetting,
}

#[repr(C)]
pub struct RawChange {
    first: Items<u8>,
    second: Items<u8>,
    kind: u8,
}

impl From<&RawChange> for Change {
    fn from(raw: &RawChange) -> Self {
        let [first, second] = [&raw.first, &raw.second].map(|text| unsafe { text.to_bytes() });
        match raw.kind {
            SET => Self::Set {
                name: first,
                value: second,
            },
            CLEAR => KeyRange::new(first, second).map_or(Self::Unknown(CLEAR), Self::Clear),
            kind => Self::Unknown(kind),
        }
    }
}

#[repr(C)]
pub struct RawRecord {
    changes: Items<RawChange>,
    version: i64,
}

impl From<RawRecord> for Record {
    fn from(raw: RawRecord) -> Self {
        let changes = unsafe { raw.changes.as_slice() };
        Self {
            version: raw.version,
            changes: changes.iter().map(Change::from).collect(),
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_settings_host_patience() -> Patience;
    fn crustacean_settings_host_connected(config: *mut RawConfig) -> *mut RawOperation;
    fn crustacean_settings_host_snapshot(config: *mut RawConfig, known: i64) -> *mut RawOperation;
    fn crustacean_settings_host_history(
        information: *const RawInformation,
        history: Collector<RawRecord>,
    );
    fn crustacean_settings_host_renewed(config: *mut RawConfig) -> *mut RawOperation;
    fn crustacean_settings_host_tell(config: *mut RawConfig, named: RawNamed) -> Outcome;
    fn crustacean_settings_host_doubt(fault: Outcome);
    fn crustacean_settings_host_complain(fault: Outcome);
    fn crustacean_settings_host_open(config: *mut RawConfig);
    fn crustacean_settings_host_announce(config: *mut RawConfig);
}

#[derive(Clone)]
struct FlowCabinet {
    config: *mut RawConfig,
    information: *const RawInformation,
}

impl Hosted for FlowCabinet {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &FlowHost { id: [0, 0] }
    }
}

impl Cabinet for FlowCabinet {
    fn patience(&self) -> Patience {
        unsafe { crustacean_settings_host_patience() }
    }

    fn connected(&self) -> Operation<()> {
        finished(unsafe { crustacean_settings_host_connected(self.config) })
    }

    fn snapshot(&self, known: i64) -> Operation<Snapshot> {
        asked(unsafe { crustacean_settings_host_snapshot(self.config, known) })
    }

    fn history(&self) -> Vec<Record> {
        collected(|history| unsafe { crustacean_settings_host_history(self.information, history) })
    }

    fn renewed(&self) -> Operation<()> {
        finished(unsafe { crustacean_settings_host_renewed(self.config) })
    }

    fn tell(&self, name: &Bytes, setting: Option<&Setting>) -> Result<(), Fault> {
        let named = RawNamed {
            name: Items::from(name.as_ref()),
            setting: setting.map_or(RawSetting::NOTHING, RawSetting::from),
        };
        unsafe { crustacean_settings_host_tell(self.config, named) }.finished()
    }

    fn doubt(&self, fault: Fault) {
        unsafe { crustacean_settings_host_doubt(fault.into()) };
    }

    fn complain(&self, fault: Fault) {
        unsafe { crustacean_settings_host_complain(fault.into()) };
    }

    fn open(&self) {
        unsafe { crustacean_settings_host_open(self.config) };
    }

    fn announce(&self) {
        unsafe { crustacean_settings_host_announce(self.config) };
    }
}

type SharedSettings = Rc<Settings>;

#[exported]
pub unsafe extern "C-unwind" fn crustacean_settings_open() -> *mut SharedSettings {
    Box::into_raw(Box::default())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_settings_close(settings: *mut SharedSettings) {
    drop(unsafe { Box::from_raw(settings) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_settings_follow(
    settings: &SharedSettings,
    config: *mut RawConfig,
    information: *const RawInformation,
    completion: RawCompletion,
) -> u64 {
    let cabinet = FlowCabinet {
        config,
        information,
    };
    completion.run(settings.clone().follow(cabinet))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_settings_find(
    settings: &SharedSettings,
    name: Items<u8>,
    found: Collector<RawSetting>,
) {
    let setting = settings.find(unsafe { name.as_slice() });
    found.extend(setting.iter().map(RawSetting::from));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_settings_within(
    settings: &SharedSettings,
    span: Span,
    found: Collector<RawNamed>,
) {
    let within = settings.within(&KeyRange::from(span));
    found.extend(within.iter().map(|(name, setting)| RawNamed {
        name: Items::from(name.as_ref()),
        setting: RawSetting::from(setting),
    }));
}
