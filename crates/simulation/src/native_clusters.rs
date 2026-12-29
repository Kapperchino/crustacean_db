use std::ptr::NonNull;

use bytes::{BufMut, Bytes};
use crustacean_exported::exported;
use crustacean_metacluster::{
    cluster::{ClusterEntry, DataCluster},
    directory::{
        Capacity, Extract, Sieve, clusters, list_clusters, list_names, list_tenants, measure,
    },
    ledger::Ledger,
    search::{find_cluster, perhaps_cluster},
    tenant::{Global, TenantState},
};
use crustacean_runtime::fault::Fault;
use crustacean_tenancy::{
    book::{Book, Named},
    lookup::{Manner, list_groups},
    stored::{storable, stored},
};

use crate::{
    database::{FlowDatabase, FlowTransaction, RawDatabase, RawTransaction},
    flow::{Outcome, RawCompletion},
    host::FlowHost,
    memory::Items,
    native_tenancy::{RawSpan, named, sized},
};

#[repr(C)]
pub struct RawExtract {
    begin: Items<u8>,
    end: Items<u8>,
    rows: i32,
    skipped: i32,
}

impl RawExtract {
    unsafe fn extract(&self) -> Extract {
        Extract {
            begin: unsafe { self.begin.to_bytes() },
            end: unsafe { self.end.to_bytes() },
            rows: self.rows as usize,
            skipped: self.skipped as usize,
        }
    }
}

#[repr(C)]
pub struct RawRevision {
    name: Items<u8>,
    previous: Items<u8>,
    updated: *const Items<u8>,
    connection: *const Items<u8>,
}

fn described(cluster: &DataCluster) -> Vec<u8> {
    [sized(&storable(&cluster.entry)), sized(&cluster.connection)].concat()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_clusters_find(
    transaction: *mut RawTransaction,
    name: Items<u8>,
    manner: Manner,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let name = unsafe { name.to_bytes() };
    completion.run(async move {
        let found = match manner {
            Manner::Within => perhaps_cluster(transaction, name).await,
            Manner::Persistent => find_cluster(transaction, name).await,
        };
        found.map(|cluster| cluster.as_ref().map(described).unwrap_or_default())
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_clusters_list(
    transaction: *mut RawTransaction,
    span: RawSpan,
    manner: Manner,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let span = unsafe { span.span() };
    completion.run(async move {
        let listed = match manner {
            Manner::Within => clusters(transaction, span).await,
            Manner::Persistent => list_clusters(transaction, span).await,
        };
        let packed = |cluster: &Named<DataCluster>| {
            [sized(&cluster.name), described(&cluster.entry)].concat()
        };
        listed.map(|clusters| -> Vec<u8> { clusters.iter().flat_map(packed).collect() })
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_clusters_revise(
    transaction: *mut RawTransaction,
    revision: RawRevision,
) -> Outcome {
    let transaction = FlowTransaction::received(transaction);
    let text = |text: *const Items<u8>| -> Option<Bytes> {
        unsafe { text.as_ref().map(|text| text.to_bytes()) }
    };
    let [name, previous] =
        [revision.name, revision.previous].map(|text| unsafe { text.to_bytes() });
    let [updated, connection] = [revision.updated, revision.connection].map(text);
    let revise = || -> Result<(), Fault> {
        let ledger = Ledger(&transaction);
        if let Some(updated) = updated {
            let previous: ClusterEntry = stored(&previous)?;
            ledger.revise(&name, &previous, &stored(&updated)?)?;
        }
        connection.map_or(Ok(()), |connection| ledger.connect(&name, &connection))
    };
    revise().into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_clusters_tenant_names(
    transaction: *mut RawTransaction,
    extract: RawExtract,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let extract = unsafe { extract.extract() };
    completion.run(async move { list_names(transaction, extract).await.map(named) })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_clusters_tenants(
    transaction: *mut RawTransaction,
    extract: RawExtract,
    stages: Items<i32>,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let extract = unsafe { extract.extract() };
    let stages = unsafe { stages.as_slice() }.to_vec();
    completion.run(async move {
        let known = |stage: &i32| {
            TenantState::of_number(*stage)
                .map_err(|_| Fault::violated("a tenant is in a known state"))
        };
        let sieve = match stages.is_empty() {
            true => Sieve::Open,
            false => Sieve::Stages(stages.iter().map(known).collect::<Result<_, _>>()?),
        };
        let listed = list_tenants(transaction, extract, sieve).await?;
        let packed = listed.iter().flat_map(|tenant| sized(&storable(tenant)));
        Ok(packed.collect::<Vec<u8>>())
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_clusters_groups(
    transaction: *mut RawTransaction,
    span: RawSpan,
    manner: Manner,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let span = unsafe { span.span() };
    completion.run(async move {
        let listed = match manner {
            Manner::Within => Book::<_, Global>::of(&transaction).groups(&span).await,
            Manner::Persistent => list_groups::<_, Global>(transaction, span).await,
        }?;
        let packed = listed
            .iter()
            .flat_map(|group| [sized(&group.name), sized(&storable(&group.entry))].concat());
        Ok(packed.collect::<Vec<u8>>())
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_clusters_measure(
    database: *mut RawDatabase,
    span: RawSpan,
    completion: RawCompletion,
) -> u64 {
    let database = NonNull::new(database).expect("a database is measured");
    let database = unsafe { FlowDatabase::adopted(database) };
    let span = unsafe { span.span() };
    completion.run(async move {
        let size = measure(FlowHost { id: [0; 2] }, database, span).await?;
        let Capacity {
            clusters,
            groups,
            allocated,
        } = size.capacity;
        let mut packed = Vec::new();
        for number in [size.tenants as i32, clusters, groups, allocated] {
            packed.put_i32_le(number);
        }
        Ok(packed)
    })
}
