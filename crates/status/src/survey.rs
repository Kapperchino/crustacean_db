use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_runtime::{coded, event::Event};

use crate::{
    json::Object,
    process::{Findings, Memory, Portrait, Process, UNREADABLE_OPEN_ERROR, describe_open_error},
    reading::{Fields, Unreadable},
    roles::{CommitProxy, Described, GrvProxy, Holder, Storage, Yardstick, describe_log},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Issues {
    pub address: Bytes,
    pub names: Vec<Bytes>,
}

coded!(Issues { address, names });

#[derive(Default)]
pub struct Survey {
    issues: BTreeMap<Bytes, Vec<Bytes>>,
    open_errors: BTreeMap<Bytes, Object>,
    memory: BTreeMap<Option<Bytes>, Memory>,
    roles: BTreeMap<Bytes, Vec<Object>>,
    lags: BTreeMap<Bytes, f64>,
    newest_log_version: i64,
    processes: Object,
}

#[derive(Default)]
pub struct Remarks {
    pub reason: Option<&'static str>,
    pub notices: Vec<Event>,
}

impl From<Vec<Event>> for Remarks {
    fn from(notices: Vec<Event>) -> Self {
        Self {
            reason: None,
            notices,
        }
    }
}

impl Survey {
    pub fn new(issues: Vec<Issues>) -> Self {
        let mut by_address: BTreeMap<Bytes, Vec<Bytes>> = BTreeMap::new();
        issues.into_iter().for_each(|Issues { address, names }| {
            by_address.entry(address).or_default().extend(names);
        });
        Self {
            issues: by_address,
            ..Self::default()
        }
    }

    pub fn note_open_error(&mut self, address: Bytes, event: &Fields) -> Remarks {
        match describe_open_error(event) {
            Ok(error) => {
                self.open_errors.insert(address, error);
                Remarks::default()
            }
            Err(unreadable) => Remarks {
                reason: Some(UNREADABLE_OPEN_ERROR),
                notices: unreadable.into_notice().into_iter().collect(),
            },
        }
    }

    pub fn note_memory(
        &mut self,
        machine: Option<Bytes>,
        metrics: &Fields,
        start: &Fields,
    ) -> Remarks {
        let memory = self.memory.entry(machine).or_default();
        let usage = memory.with(metrics, start);
        *memory = usage.memory;
        Remarks::from(usage.notice.into_iter().collect::<Vec<_>>())
    }

    fn add_role(&mut self, address: Bytes, role: Object) {
        self.roles.entry(address).or_default().push(role);
    }

    pub fn note_holder(&mut self, holder: Holder) {
        let role = holder.describe();
        self.add_role(holder.address, role);
    }

    pub fn note_coordinator(&mut self, address: Bytes) {
        self.add_role(address, Object::default().with("role", "coordinator"));
    }

    fn add_described<T>(&mut self, holder: Holder, described: Described<T>) -> Remarks {
        self.add_role(holder.address, described.document);
        described.notices.into()
    }

    pub fn note_commit_proxy(
        &mut self,
        holder: Holder,
        proxy: &CommitProxy,
    ) -> Result<Remarks, Unreadable> {
        let described = proxy.describe(&holder)?;
        Ok(self.add_described(holder, described))
    }

    pub fn note_grv_proxy(
        &mut self,
        holder: Holder,
        proxy: &GrvProxy,
    ) -> Result<Remarks, Unreadable> {
        let described = proxy.describe(&holder)?;
        Ok(self.add_described(holder, described))
    }

    pub fn note_log(&mut self, holder: Holder, event: &Fields) -> Result<Remarks, Unreadable> {
        let described = describe_log(&holder, event)?;
        self.newest_log_version = self.newest_log_version.max(described.finding);
        Ok(self.add_described(holder, described))
    }

    pub fn note_storage(
        &mut self,
        holder: Holder,
        storage: &Storage,
        yardstick: Yardstick,
    ) -> Result<Remarks, Unreadable> {
        let yardstick = Yardstick {
            newest_log_version: self.newest_log_version,
            ..yardstick
        };
        let described = storage.describe(&holder, &yardstick)?;
        if let Some(lag) = described.finding.filter(|lag| *lag != -1.0) {
            self.lags.insert(holder.address.clone(), lag);
        }
        Ok(self.add_described(holder, described))
    }

    pub fn note_process(&mut self, asked: Subject<'_>) -> Remarks {
        let Subject {
            place,
            name,
            machine,
            process,
        } = asked;
        let findings = Findings {
            memory: self.memory.get(machine).copied().unwrap_or_default(),
            issues: self.issues.get(&process.address).map_or(&[], Vec::as_slice),
            open_error: self.open_errors.get(&process.address),
            lag: self.lags.get(place).copied(),
            roles: self.roles.get(place).map_or(&[], Vec::as_slice),
        };
        let Portrait {
            document,
            gap,
            notices,
        } = process.describe(&findings);
        self.processes.put(name, document);
        Remarks {
            reason: gap.map(|gap| gap.reason()),
            notices,
        }
    }

    pub fn processes(&self) -> &Object {
        &self.processes
    }
}

pub struct Subject<'a> {
    pub place: &'a Bytes,
    pub name: &'a Bytes,
    pub machine: &'a Option<Bytes>,
    pub process: &'a Process,
}
