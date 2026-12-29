use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};
use crustacean_tenancy::{
    book::Realm,
    entry::{Latch, LockWish, Tenant, TenantEntry},
};
use crustacean_wire::{inline, layout::Shape, table, uid::Uid};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum TenantState {
    Registering,
    Ready,
    Removing,
    UpdatingConfiguration,
    Renaming,
    Failed,
}

impl TenantState {
    const ALL: [Self; 6] = [
        Self::Registering,
        Self::Ready,
        Self::Removing,
        Self::UpdatingConfiguration,
        Self::Renaming,
        Self::Failed,
    ];

    fn of_bytes(bytes: [u8; 4]) -> anyhow::Result<Self> {
        Self::of_number(i32::from_le_bytes(bytes))
    }

    pub fn of_number(number: i32) -> anyhow::Result<Self> {
        let known = Self::ALL.into_iter().find(|state| *state as i32 == number);
        anyhow::Context::context(known, "a tenant is in an unknown state")
    }
}

inline!(
    TenantState,
    Shape::scalar(4),
    |state: TenantState| (state as i32).to_le_bytes(),
    TenantState::of_bytes
);

table!(AssignedTenant = 12247338 => {
    id: i64,
    name: Bytes,
    state: TenantState,
    latch: Latch,
    holder: Option<Uid>,
    group: Option<Bytes>,
    cluster: Bytes,
    revision: i64,
    destination: Option<Bytes>,
    error: Bytes,
});

table!(AssignedGroup = 1082739 => { cluster: Bytes });

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Setting {
    pub name: Bytes,
    pub value: Option<Bytes>,
}

impl Tenant for AssignedTenant {
    fn id(&self) -> i64 {
        self.id
    }

    fn name(&self) -> &Bytes {
        &self.name
    }
}

impl AssignedTenant {
    pub fn local(&self) -> TenantEntry {
        TenantEntry {
            id: self.id,
            name: self.name.clone(),
            latch: self.latch,
            holder: self.holder,
            group: self.group.clone(),
            revision: self.revision,
        }
    }

    pub fn adopted(tenant: TenantEntry, cluster: Bytes) -> Self {
        Self {
            id: tenant.id,
            name: tenant.name,
            state: TenantState::Ready,
            latch: tenant.latch,
            holder: tenant.holder,
            group: tenant.group,
            cluster,
            revision: tenant.revision,
            destination: None,
            error: Bytes::new(),
        }
    }

    pub fn agrees_with(&self, local: &TenantEntry) -> bool {
        self.group == local.group && self.latch == local.latch && self.holder == local.holder
    }

    pub fn is_configured_like(&self, other: &Self) -> bool {
        self.group == other.group && self.latch == other.latch && self.holder == other.holder
    }

    pub fn in_state(self, state: TenantState) -> Self {
        Self { state, ..self }
    }

    pub fn latched(self, wish: LockWish) -> Self {
        Self {
            latch: wish.latch,
            holder: wish.holder(),
            ..self
        }
    }

    pub fn configured(self, host: &impl Host, setting: Setting) -> Result<Self, Fault> {
        match (&setting.name[..], setting.value) {
            (b"tenant_group", group) => Ok(Self { group, ..self }),
            (b"assigned_cluster", Some(cluster)) => Ok(Self { cluster, ..self }),
            _ => {
                host.report(
                    Event::new(Severity::Alarm, c"UnknownTenantConfigurationParameter")
                        .detail(c"Parameter", &setting.name),
                );
                Err(Fault::genuine(ErrorCode::INVALID_TENANT_CONFIGURATION))
            }
        }
    }
}

#[derive(Clone)]
pub struct Global;

impl Realm for Global {
    type Tenant = AssignedTenant;
    type Group = AssignedGroup;

    const SPACE: &'static [u8] = b"tenant/";
}
