use bytes::Bytes;
use crustacean_core::tuple::printable;
use crustacean_runtime::fault::Fault;
use crustacean_wire::{table, uid::Uid};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum ClusterKind {
    Standalone,
    Management,
    Data,
}

impl ClusterKind {
    const ALL: [Self; 3] = [Self::Standalone, Self::Management, Self::Data];
}

table!(RegistrationEntry = 13448589 => {
    kind: i32,
    metacluster_name: Bytes,
    name: Bytes,
    metacluster_id: Uid,
    id: Uid,
});

#[derive(Clone, Debug, PartialEq)]
pub struct Registration {
    pub kind: ClusterKind,
    pub metacluster_name: Bytes,
    pub metacluster_id: Uid,
    pub name: Bytes,
    pub id: Uid,
}

impl Registration {
    pub fn of_management(metacluster_name: Bytes, metacluster_id: Uid) -> Self {
        Self {
            kind: ClusterKind::Management,
            name: metacluster_name.clone(),
            id: metacluster_id,
            metacluster_name,
            metacluster_id,
        }
    }

    pub fn into_data_cluster(self, name: Bytes, id: Uid) -> Result<Self, Fault> {
        let is_distinct = self.metacluster_name != name && self.metacluster_id != id;
        (self.kind == ClusterKind::Management && is_distinct)
            .then(|| Self {
                kind: ClusterKind::Data,
                name,
                id,
                ..self
            })
            .ok_or_else(|| Fault::violated("a data cluster differs from its management cluster"))
    }

    pub fn into_management(self) -> Self {
        match self.kind {
            ClusterKind::Data => Self::of_management(self.metacluster_name, self.metacluster_id),
            ClusterKind::Standalone | ClusterKind::Management => self,
        }
    }

    pub fn description(&self) -> String {
        let metacluster = format!(
            "metacluster name: {}, metacluster id: {}",
            printable(&self.metacluster_name),
            self.metacluster_id.abbreviated()
        );
        match self.kind {
            ClusterKind::Management => metacluster,
            ClusterKind::Standalone | ClusterKind::Data => format!(
                "{metacluster}, data cluster name: {}, data cluster id: {}",
                printable(&self.name),
                self.id.abbreviated()
            ),
        }
    }

    pub fn matches(&self, other: &Self) -> bool {
        let is_same_metacluster = self.metacluster_name == other.metacluster_name
            && self.metacluster_id == other.metacluster_id;
        let is_same_cluster = self.name == other.name && self.id == other.id;
        is_same_metacluster
            && match (self.kind, other.kind) {
                (ClusterKind::Data, ClusterKind::Data) => is_same_cluster,
                _ => true,
            }
    }
}

impl TryFrom<RegistrationEntry> for Registration {
    type Error = Fault;

    fn try_from(entry: RegistrationEntry) -> Result<Self, Fault> {
        let kind = ClusterKind::ALL
            .into_iter()
            .find(|kind| *kind as i32 == entry.kind)
            .ok_or_else(|| Fault::violated("a registration names a known kind of cluster"))?;
        Ok(Self {
            kind,
            metacluster_name: entry.metacluster_name,
            metacluster_id: entry.metacluster_id,
            name: entry.name,
            id: entry.id,
        })
    }
}

impl From<Registration> for RegistrationEntry {
    fn from(registration: Registration) -> Self {
        Self {
            kind: registration.kind as i32,
            metacluster_name: registration.metacluster_name,
            name: registration.name,
            metacluster_id: registration.metacluster_id,
            id: registration.id,
        }
    }
}
