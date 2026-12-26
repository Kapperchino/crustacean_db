use bytes::{BufMut, Bytes};
use crustacean_backup::uid::Uid;
use crustacean_exported::exported;
use crustacean_runtime::fault::Fault;
use crustacean_tenancy::{
    book::{Book, Handle, Listed, Local, Span},
    configuration::{change_lock, configure},
    creation::{Creation, Limits, create, create_tenant, next_id},
    entry::{Latch, LockWish, TenantEntry},
    kind::{confirm_kind, kind_of},
    lookup::{Manner, find_group, find_tenant, list_groups, list_names, list_tenants},
    registration::ClusterKind,
    removal::{remove, remove_tenant},
    renaming::{Renaming, Subject, rename, rename_tenant},
    stored::{storable, stored},
};

use crate::{
    database::{FlowTransaction, RawTransaction},
    flow::RawCompletion,
    host::FlowHost,
    memory::Items,
};

const HOST: FlowHost = FlowHost { id: [0; 2] };

#[repr(C)]
pub struct RawHandle {
    id: i64,
    name: *const Items<u8>,
}

impl RawHandle {
    pub unsafe fn handle(&self) -> Handle {
        unsafe { self.name.as_ref() }.map_or(Handle::Id(self.id), |name| {
            Handle::Name(unsafe { name.to_bytes() })
        })
    }
}

#[repr(C)]
pub struct RawSpan {
    begin: Items<u8>,
    end: Items<u8>,
    rows: i32,
}

impl RawSpan {
    unsafe fn span(&self) -> Span {
        Span {
            begin: unsafe { self.begin.to_bytes() },
            end: unsafe { self.end.to_bytes() },
            rows: self.rows as usize,
        }
    }
}

#[repr(C)]
pub struct RawRenaming {
    from: Items<u8>,
    to: Items<u8>,
}

impl RawRenaming {
    pub unsafe fn renaming(&self) -> Renaming {
        Renaming {
            from: unsafe { self.from.to_bytes() },
            to: unsafe { self.to.to_bytes() },
        }
    }
}

unsafe fn entry(encoded: Items<u8>) -> Result<TenantEntry, Fault> {
    stored(&unsafe { encoded.to_bytes() })
}

fn sized(text: &[u8]) -> Vec<u8> {
    let mut sized = Vec::with_capacity(size_of::<i32>() + text.len());
    sized.put_i32_le(text.len() as i32);
    sized.put_slice(text);
    sized
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenancy_kind(
    transaction: *mut RawTransaction,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    completion.run(async move { kind_of(&transaction).await.map(|kind| kind as u64) })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenancy_confirm(
    transaction: *mut RawTransaction,
    kind: ClusterKind,
    completion: RawCompletion,
) -> u64 {
    completion.run(confirm_kind(FlowTransaction::received(transaction), kind))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenancy_find(
    transaction: *mut RawTransaction,
    handle: RawHandle,
    manner: Manner,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let handle = unsafe { handle.handle() };
    completion.run(async move {
        let found = match manner {
            Manner::Within => Book::<_, Local>::of(&transaction).perhaps(handle).await,
            Manner::Persistent => find_tenant::<_, Local>(transaction, handle).await,
        };
        found.map(|entry| entry.as_ref().map(storable))
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenancy_next_id(
    transaction: *mut RawTransaction,
    completion: RawCompletion,
) -> u64 {
    completion.run(next_id(HOST, FlowTransaction::received(transaction)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenancy_create(
    transaction: *mut RawTransaction,
    newcomer: Items<u8>,
    kind: ClusterKind,
    limits: Limits,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let newcomer = unsafe { entry(newcomer) };
    completion.run(async move {
        let creation = create(transaction, newcomer?, kind, limits).await?;
        let novelty = match creation {
            Creation::Created(_) => 1,
            Creation::Existing(_) | Creation::Buried => 0,
        };
        let entry = creation.entry().as_ref().map(storable).unwrap_or_default();
        Ok(vec![Bytes::from(vec![novelty]), entry])
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenancy_create_tenant(
    transaction: *mut RawTransaction,
    newcomer: Items<u8>,
    kind: ClusterKind,
    limits: Limits,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let newcomer = unsafe { entry(newcomer) };
    completion.run(async move {
        let created = create_tenant(HOST, transaction, newcomer?, kind, limits).await?;
        Ok(created.as_ref().map(storable))
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenancy_remove(
    transaction: *mut RawTransaction,
    id: i64,
    kind: ClusterKind,
    limits: Limits,
    completion: RawCompletion,
) -> u64 {
    completion.run(remove(
        FlowTransaction::received(transaction),
        id,
        kind,
        limits,
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenancy_remove_tenant(
    transaction: *mut RawTransaction,
    name: Items<u8>,
    id: *const i64,
    kind: ClusterKind,
    limits: Limits,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let (name, id) = unsafe { (name.to_bytes(), id.as_ref().copied()) };
    completion.run(remove_tenant(HOST, transaction, name, id, kind, limits))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenancy_configure(
    transaction: *mut RawTransaction,
    original: Items<u8>,
    updated: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let (original, updated) = unsafe { (entry(original), entry(updated)) };
    completion.run(async move { configure(transaction, original?, updated?).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenancy_change_lock(
    transaction: *mut RawTransaction,
    tenant: i64,
    latch: u8,
    id: Uid,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let Uid([first, second]) = id;
    let id = crustacean_wire::uid::Uid { first, second };
    completion.run(async move {
        let latch =
            Latch::of_byte([latch]).map_err(|_| Fault::violated("a lock state is known"))?;
        change_lock(transaction, tenant, LockWish { latch, id }).await
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenancy_rename(
    transaction: *mut RawTransaction,
    names: RawRenaming,
    id: *const i64,
    revision: *const i64,
    limits: Limits,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let names = unsafe { names.renaming() };
    let (id, revision) = unsafe { (id.as_ref().copied(), revision.as_ref().copied()) };
    let subject = id
        .zip(revision)
        .map_or(Subject::Standalone(id), |(id, revision)| {
            Subject::Assigned { id, revision }
        });
    completion.run(rename(transaction, names, subject, limits))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenancy_rename_tenant(
    transaction: *mut RawTransaction,
    names: RawRenaming,
    id: *const i64,
    limits: Limits,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let (names, id) = unsafe { (names.renaming(), id.as_ref().copied()) };
    completion.run(rename_tenant(HOST, transaction, names, id, limits))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenancy_names(
    transaction: *mut RawTransaction,
    span: RawSpan,
    manner: Manner,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let span = unsafe { span.span() };
    completion.run(async move {
        let listed = match manner {
            Manner::Within => Book::<_, Local>::of(&transaction).names(&span).await,
            Manner::Persistent => list_names(transaction, span).await,
        };
        let packed = |listed: Vec<Listed>| -> Vec<u8> {
            let rows = listed.iter();
            rows.flat_map(|tenant| [sized(&tenant.name), tenant.id.to_le_bytes().to_vec()].concat())
                .collect()
        };
        listed.map(packed)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenancy_tenants(
    transaction: *mut RawTransaction,
    span: RawSpan,
    manner: Manner,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let span = unsafe { span.span() };
    completion.run(async move {
        let listed = match manner {
            Manner::Within => Book::<_, Local>::of(&transaction).tenants(span).await,
            Manner::Persistent => list_tenants(transaction, span).await,
        };
        listed.map(|entries| -> Vec<u8> {
            let entries = entries.iter();
            entries.flat_map(|entry| sized(&storable(entry))).collect()
        })
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenancy_group(
    transaction: *mut RawTransaction,
    name: Items<u8>,
    manner: Manner,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let name = unsafe { name.to_bytes() };
    completion.run(async move {
        let found = match manner {
            Manner::Within => {
                let book = Book::<_, Local>::of(&transaction);
                book.known_group(&name).await
            }
            Manner::Persistent => find_group::<_, Local>(transaction, &name).await,
        };
        found.map(|group| group.as_ref().map(storable))
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tenancy_groups(
    transaction: *mut RawTransaction,
    span: RawSpan,
    manner: Manner,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let span = unsafe { span.span() };
    completion.run(async move {
        let listed = match manner {
            Manner::Within => Book::<_, Local>::of(&transaction).groups(&span).await,
            Manner::Persistent => list_groups(transaction, span).await,
        };
        listed.map(|groups| -> Vec<u8> {
            let groups = groups.iter();
            groups
                .flat_map(|group| [sized(&group.name), sized(&storable(&group.entry))].concat())
                .collect()
        })
    })
}
