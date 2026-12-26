use std::fmt::Debug;

use bytes::Bytes;
use crustacean_metacluster::{
    cluster::ClusterEntry,
    tenant::{AssignedGroup, AssignedTenant},
};
use crustacean_runtime::fault::Fault;
use crustacean_tenancy::{
    entry::{Cleanup, GroupEntry, TenantEntry},
    registration::RegistrationEntry,
    stored::{storable, stored},
};
use crustacean_wire::{identity::Identified, value::Member};

fn unhex(text: &str) -> Bytes {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap())
        .collect()
}

fn rewritten<M: Identified + Member + Debug>(recorded: &Bytes) -> Result<Bytes, Fault> {
    stored::<M>(recorded).map(|entry| storable(&entry))
}

#[test]
fn entries_are_stored_as_foundationdb_stores_them() {
    include_str!("stored.txt").lines().for_each(|line| {
        let (kind, recorded) = line.split_once(' ').unwrap();
        let recorded = unhex(recorded);
        let written = match kind {
            "assigned" => rewritten::<AssignedTenant>(&recorded),
            "assigned_group" => rewritten::<AssignedGroup>(&recorded),
            "cleanup" => rewritten::<Cleanup>(&recorded),
            "cluster" => rewritten::<ClusterEntry>(&recorded),
            "group" => rewritten::<GroupEntry>(&recorded),
            "local" => rewritten::<TenantEntry>(&recorded),
            _ => rewritten::<RegistrationEntry>(&recorded),
        };
        assert_eq!(written, Ok(recorded), "{kind}");
    });
}
