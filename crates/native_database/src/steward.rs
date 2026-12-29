use bytes::Bytes;
use crustacean_backup::uid::Uid;
use crustacean_core::error::ErrorCode;
use crustacean_core::key::KeyRange;
use crustacean_management::steward::{Audit, Presence, Steward, force_recovery};
use crustacean_native_client::race::first;
use crustacean_native_network::{
    service::{Interface, Place},
    station::Native,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        audit::{AuditType, TriggerAuditRequest},
        cluster::{ClusterInterface, ForceRecoveryRequest},
        settings::{StoreKind, StoreType},
    },
    uid::Uid as WireId,
};
use futures::{FutureExt, future::ready};

use crate::{database::NativeDatabase, leader::controller_of};

const AUDIT_PATIENCE: f64 = 60.0;
const MISUSED: Fault = Fault::genuine(ErrorCode::CLIENT_INVALID_OPERATION);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Engine(pub StoreKind);

#[derive(Clone, Debug, PartialEq, Eq)]
enum Commission {
    Recovery(Bytes),
    Audit(Audit, Engine),
}

struct NativeSteward {
    database: NativeDatabase,
    commission: Commission,
}

impl TryFrom<i32> for Engine {
    type Error = Fault;

    fn try_from(number: i32) -> Result<Self, Fault> {
        match number {
            2 => Ok(Self(StoreKind::SsdBtreeV2)),
            5 => Ok(Self(StoreKind::SsdRocksDbV1)),
            6 => Ok(Self(StoreKind::SsdShardedRocksDb)),
            8 => Ok(Self(StoreKind::Undecided)),
            _ => Err(Fault::genuine(ErrorCode::UNKNOWN_STORAGE_ENGINE)),
        }
    }
}

fn audit_type(number: i32) -> Result<AuditType, Fault> {
    match number {
        1 => Ok(AuditType::ValidateHighAvailability),
        2 => Ok(AuditType::ValidateReplica),
        3 => Ok(AuditType::ValidateLocationMetadata),
        4 => Ok(AuditType::ValidateStorageServerShard),
        _ => Err(MISUSED),
    }
}

impl NativeSteward {
    fn controller(&self) -> Option<ClusterInterface> {
        let elected = self.database.leadership().get();
        elected.and_then(|elected| elected.controller())
    }
}

impl Steward for NativeSteward {
    type Host = Native;

    fn host(&self) -> &Native {
        self.database.host()
    }

    fn presence(&self) -> Presence {
        match self.controller() {
            Some(_) => Presence::Known,
            None => Presence::Unknown,
        }
    }

    fn changed(&self) -> Operation<()> {
        self.database.leadership().next_change().boxed_local()
    }

    fn recover(&self) -> Operation<()> {
        let database = self.database.clone();
        match &self.commission {
            Commission::Audit(..) => ready(Err(MISUSED)).boxed_local(),
            Commission::Recovery(datacenter) => {
                let datacenter = datacenter.clone();
                async move {
                    let controller = controller_of(&database.leadership()).await?;
                    let place = Place::from(&controller.force_recovery);
                    let interface = Interface::at(database.network(), place);
                    let request = |reply| ForceRecoveryRequest { datacenter, reply };
                    interface.inquire(0, request).await.map(drop)
                }
                .boxed_local()
            }
        }
    }

    fn audit(&self) -> Operation<Uid> {
        let database = self.database.clone();
        match &self.commission {
            Commission::Recovery(_) => ready(Err(MISUSED)).boxed_local(),
            Commission::Audit(audit, Engine(engine)) => {
                let kind = *engine;
                let (number, range, id, cancel) = match audit.clone() {
                    Audit::Trigger { kind, range } => (kind, range, Uid::default(), Flag::Off),
                    Audit::Cancel { kind, id } => {
                        (kind, KeyRange::until_key(Bytes::new()), id, Flag::On)
                    }
                };
                async move {
                    let controller = controller_of(&database.leadership()).await?;
                    let place = Place::from(&controller.trigger_audit);
                    let interface = Interface::at(database.network(), place);
                    let audited = audit_type(number)?;
                    let Uid([first, second]) = id;
                    let request = |reply| TriggerAuditRequest {
                        kind: audited,
                        range,
                        id: WireId { first, second },
                        cancel,
                        reply,
                        store_type: StoreType { kind },
                    };
                    let answered = interface.inquire(0, request).await?;
                    let WireId { first, second } = answered.answer.id;
                    Ok(Uid([first, second]))
                }
                .boxed_local()
            }
        }
    }
}

pub async fn recover_into(database: NativeDatabase, datacenter: Bytes) -> Result<(), Fault> {
    let commission = Commission::Recovery(datacenter);
    let steward = NativeSteward {
        database,
        commission,
    };
    force_recovery(&steward).await
}

pub async fn audit(database: NativeDatabase, audit: Audit, engine: Engine) -> Result<Uid, Fault> {
    let host = database.host().clone();
    let steward = NativeSteward {
        database,
        commission: Commission::Audit(audit.clone(), engine),
    };
    let expired = async {
        let elapsed = host.pause(AUDIT_PATIENCE, Priority::DEFAULT_DELAY).await;
        elapsed.and(Err(Fault::genuine(ErrorCode::TIMED_OUT)))
    };
    first(audit.request(&steward), expired).await
}
