use bytes::Bytes;
use crustacean_exported::exported;
use crustacean_metacluster::{
    cluster::ClusterUsage,
    cluster_registration::{Application, ClusterName, Registering},
    cluster_removal::{Removal, Removing, Rigor, Vantage},
    cluster_restore::{Authority, Effect, Joining, PrefixReuse, Restoration, Restoring},
    foundation::{Charter, ModeCheck, Verdict, dissolve, found},
};
use crustacean_tenancy::creation::{IdPrefix, Limits};

use crate::{desk::RawDesk, flow::RawCompletion, memory::Items, native_assignments::FlowTerritory};

#[repr(C)]
pub struct RawApplication {
    name: Items<u8>,
    connection: Items<u8>,
    tenant_groups: i32,
    batch: i32,
}

#[repr(C)]
pub struct RawRemoval {
    name: Items<u8>,
    vantage: Vantage,
    rigor: Rigor,
    patience: f64,
    batch: i32,
}

#[repr(C)]
pub struct RawRestoration {
    name: Items<u8>,
    connection: Items<u8>,
    authority: Authority,
    effect: Effect,
    joining: Joining,
    reuse: PrefixReuse,
    limits: Limits,
    batch: i32,
}

#[repr(C)]
pub struct RawMessages {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_membership_tell(messages: *mut RawMessages, message: Items<u8>);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_membership_restore(
    desk: *mut RawDesk,
    restoration: RawRestoration,
    messages: *mut RawMessages,
    completion: RawCompletion,
) -> u64 {
    let territory = FlowTerritory::received(desk);
    let restoration = Restoration {
        name: unsafe { restoration.name.to_bytes() },
        connection: unsafe { restoration.connection.to_bytes() },
        authority: restoration.authority,
        effect: restoration.effect,
        joining: restoration.joining,
        reuse: restoration.reuse,
        batch: usize::try_from(restoration.batch).unwrap_or(1).max(1),
        limits: restoration.limits,
    };
    let tell = move |message: &str| unsafe {
        crustacean_membership_tell(messages, message.as_bytes().into());
    };
    completion.run(Restoring::new(territory, restoration, tell).run())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_membership_register(
    desk: *mut RawDesk,
    application: RawApplication,
    completion: RawCompletion,
) -> u64 {
    let territory = FlowTerritory::received(desk);
    let [name, connection] =
        [application.name, application.connection].map(|text| unsafe { text.to_bytes() });
    let capacity = ClusterUsage {
        tenant_groups: application.tenant_groups,
    };
    let batch = application.batch as usize;
    completion.run(async move {
        let application = Application {
            name: ClusterName::new(name)?,
            connection,
            capacity,
        };
        Registering::new(territory, application, batch).run().await
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_membership_remove(
    desk: *mut RawDesk,
    removal: RawRemoval,
    completion: RawCompletion,
) -> u64 {
    let territory = FlowTerritory::received(desk);
    let vantage = removal.vantage;
    let removal = Removal {
        name: unsafe { removal.name.to_bytes() },
        rigor: removal.rigor,
        patience: removal.patience,
        batch: removal.batch as usize,
        suspect: None,
    };
    completion.run(async move {
        let notice = Removing::new(territory, removal).run(vantage).await;
        notice.map(|notice| notice as i64)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_membership_found(
    desk: *mut RawDesk,
    name: Items<u8>,
    prefix: i64,
    mode_check: ModeCheck,
    completion: RawCompletion,
) -> u64 {
    let territory = FlowTerritory::received(desk);
    let name = unsafe { name.to_bytes() };
    completion.run(async move {
        let charter = Charter {
            prefix: IdPrefix::new(prefix)?,
            name: ClusterName::new(name)?,
            mode_check,
        };
        Ok(match found(territory, charter).await? {
            Verdict::Founded => None,
            Verdict::Refused(complaint) => Some(Bytes::from(complaint)),
        })
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_membership_dissolve(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(dissolve(FlowTerritory::received(desk)))
}
