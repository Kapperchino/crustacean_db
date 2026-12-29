use bytes::Bytes;
use crustacean_backup::uid::Uid;
use crustacean_console::desk::{AuditKind, AuditOrder, AuditPhase, AuditRecord};
use crustacean_core::error::ErrorCode;
use crustacean_management::steward::Audit;
use crustacean_native_database::steward::Engine;
use crustacean_runtime::fault::Fault;
use crustacean_wire::interface::{audit::AuditStorageState, configuration::Document};

const ANY_ENGINE: i32 = 8;
const UNREADABLE: Fault = Fault::genuine(ErrorCode::SERIALIZATION_FAILED);

pub struct Order {
    pub audit: Audit,
    pub engine: Engine,
}

impl TryFrom<&AuditOrder> for Order {
    type Error = Fault;

    fn try_from(order: &AuditOrder) -> Result<Self, Fault> {
        match order.clone() {
            AuditOrder::Start(kind, range, engine) => Ok(Self {
                audit: Audit::Trigger {
                    kind: kind as i32,
                    range,
                },
                engine: engine.try_into()?,
            }),
            AuditOrder::Cancel(kind, id) => Ok(Self {
                audit: Audit::Cancel {
                    kind: kind as i32,
                    id,
                },
                engine: ANY_ENGINE.try_into()?,
            }),
        }
    }
}

pub fn record(stored: &[u8]) -> Result<AuditRecord, Fault> {
    let state = AuditStorageState::read(&Bytes::copy_from_slice(stored));
    let state = state.map_err(|_| UNREADABLE)?;
    Ok(AuditRecord {
        id: Uid([state.id.first, state.id.second]),
        range: state.range,
        kind: AuditKind::try_from(state.kind as i32)?,
        phase: AuditPhase(state.phase as i32),
        mistake: state.error,
    })
}
