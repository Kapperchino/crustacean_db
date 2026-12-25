use crustacean_exported::exported;
use std::{collections::BTreeSet, ffi::c_void, mem::MaybeUninit};

use bytes::Bytes;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_shard_movement::{
    enquiries::{
        Location, Replication, Roster, await_print_signal, claim_replicas, current_activity,
        locations, poll_lease, rebalance_ignored, sources, take_roster, update_replicas,
        wait_until_enabled,
    },
    identity::Id,
    inventory::{
        Duty, Home, Inventory, Listing, ModeCheck, Request, Restored, Split, Standing, Stock,
        take_inventory,
    },
    lease::Lease,
    tuning::Switch,
};
use futures::TryFutureExt;

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    memory::{Items, Span},
    move_database::{FlowTransaction, RawTransaction, text},
    moves::{FlowMover, FlowServer, RawMover, RawServer},
};

type Key = Items<u8>;

#[repr(C)]
pub struct RawStock {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawListing {
    id: Id,
    datacenter: *mut c_void,
    duty: Duty,
}

#[repr(C)]
pub struct RawSplit {
    primary: Items<Id>,
    remote: Items<Id>,
}

#[repr(C)]
pub struct RawHome {
    begin: Key,
    sources: RawSplit,
    destinations: RawSplit,
    moving: Switch,
    source_move: Id,
    destination_move: Id,
}

#[repr(C)]
struct RawRestored {
    value: Key,
    sources: RawSplit,
    destinations: RawSplit,
    standing: Standing,
}

#[repr(C)]
struct RawInventory {
    healthy_zone: Items<Key>,
    mode: i32,
    primary_teams: Items<Items<Id>>,
    remote_teams: Items<Items<Id>>,
    homes: Items<RawHome>,
    tombstones: Items<Id>,
    moves: Items<RawRestored>,
}

#[repr(C)]
struct RawLocation {
    keys: Span,
    servers: Items<*mut RawServer>,
}

unsafe extern "C-unwind" {
    fn crustacean_stock_close(stock: *mut RawStock);
    fn crustacean_stock_load_ranges(stock: *mut RawStock) -> *mut RawOperation;
    fn crustacean_stock_load_workers(
        stock: *mut RawStock,
        transaction: *mut RawTransaction,
    ) -> *mut RawOperation;
    fn crustacean_stock_load_roster(
        stock: *mut RawStock,
        transaction: *mut RawTransaction,
    ) -> *mut RawOperation;
    fn crustacean_stock_admit(
        stock: *mut RawStock,
        listing: Key,
        admitted: *mut MaybeUninit<RawListing>,
    ) -> Outcome;
    fn crustacean_stock_receive(stock: *mut RawStock, inventory: *const RawInventory);
    fn crustacean_sources_receive(context: *mut c_void, servers: Items<Id>, complete: Items<Id>);
    fn crustacean_locations_receive(context: *mut c_void, locations: Items<RawLocation>);
}

struct FlowStock(*mut RawStock);

impl Drop for FlowStock {
    fn drop(&mut self) {
        unsafe { crustacean_stock_close(self.0) };
    }
}

impl Stock<FlowTransaction> for &FlowStock {
    fn load_ranges(&self) -> Operation<()> {
        finished(unsafe { crustacean_stock_load_ranges(self.0) })
    }

    fn load_workers(&self, transaction: &FlowTransaction) -> Operation<()> {
        finished(unsafe { crustacean_stock_load_workers(self.0, transaction.raw()) })
    }

    fn admit(&self, listing: &Bytes) -> Result<Listing, Fault> {
        let mut admitted = MaybeUninit::uninit();
        let listing = Items::from(listing.as_ref());
        unsafe { crustacean_stock_admit(self.0, listing, &raw mut admitted) }.result()?;
        let raw = unsafe { admitted.assume_init() };
        Ok(Listing {
            id: raw.id,
            datacenter: (!raw.datacenter.is_null()).then(|| text(raw.datacenter)),
            duty: raw.duty,
        })
    }
}

impl Roster<FlowTransaction> for FlowStock {
    fn load(&self, transaction: &FlowTransaction) -> Operation<()> {
        finished(unsafe { crustacean_stock_load_roster(self.0, transaction.raw()) })
    }
}

fn keys<'a>(keys: impl IntoIterator<Item = &'a Bytes>) -> Vec<Key> {
    keys.into_iter()
        .map(|key| Items::from(key.as_ref()))
        .collect()
}

fn teams(teams: &BTreeSet<Vec<Id>>) -> Vec<Items<Id>> {
    teams
        .iter()
        .map(|team| Items::from(team.as_slice()))
        .collect()
}

impl From<&Split> for RawSplit {
    fn from(split: &Split) -> Self {
        Self {
            primary: Items::from(split.primary.as_slice()),
            remote: Items::from(split.remote.as_slice()),
        }
    }
}

impl From<&Home> for RawHome {
    fn from(home: &Home) -> Self {
        let (moving, destinations) = match &home.destinations {
            Some(destinations) => (Switch::On, RawSplit::from(destinations)),
            None => (
                Switch::Off,
                RawSplit {
                    primary: Items::from(&[][..]),
                    remote: Items::from(&[][..]),
                },
            ),
        };
        Self {
            begin: Items::from(home.begin.as_ref()),
            sources: RawSplit::from(&home.sources),
            destinations,
            moving,
            source_move: home.source_move,
            destination_move: home.destination_move,
        }
    }
}

impl RawSplit {
    pub unsafe fn to_split(&self) -> Split {
        Split {
            primary: unsafe { self.primary.as_slice() }.to_vec(),
            remote: unsafe { self.remote.as_slice() }.to_vec(),
        }
    }
}

impl RawHome {
    pub unsafe fn to_home(&self) -> Home {
        Home {
            begin: unsafe { self.begin.to_bytes() },
            sources: unsafe { self.sources.to_split() },
            destinations: self
                .moving
                .is_on()
                .then(|| unsafe { self.destinations.to_split() }),
            source_move: self.source_move,
            destination_move: self.destination_move,
        }
    }
}

impl From<&Restored> for RawRestored {
    fn from(restored: &Restored) -> Self {
        Self {
            value: Items::from(restored.value.as_ref()),
            sources: RawSplit::from(&restored.sources),
            destinations: RawSplit::from(&restored.destinations),
            standing: restored.standing,
        }
    }
}

impl FlowStock {
    fn receive(&self, inventory: &Inventory) {
        let healthy_zone = keys(&inventory.healthy_zone);
        let (primary, remote) = (
            teams(&inventory.primary_teams),
            teams(&inventory.remote_teams),
        );
        let homes: Vec<RawHome> = inventory.homes.iter().map(RawHome::from).collect();
        let moves: Vec<RawRestored> = inventory.moves.values().map(RawRestored::from).collect();
        let raw = RawInventory {
            healthy_zone: Items::from(healthy_zone.as_slice()),
            mode: inventory.mode,
            primary_teams: Items::from(primary.as_slice()),
            remote_teams: Items::from(remote.as_slice()),
            homes: Items::from(homes.as_slice()),
            tombstones: Items::from(inventory.tombstones.as_slice()),
            moves: Items::from(moves.as_slice()),
        };
        unsafe { crustacean_stock_receive(self.0, &raw) };
    }
}

unsafe fn optional(key: &Items<Key>) -> Option<Bytes> {
    let mut keys = unsafe { key.as_slice() }.iter();
    keys.next().map(|key| unsafe { key.to_bytes() })
}

unsafe fn optionals(keys: &Items<Items<Key>>) -> Vec<Option<Bytes>> {
    let keys = unsafe { keys.as_slice() }.iter();
    keys.map(|key| unsafe { optional(key) }).collect()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inventory_take(
    mover: *mut RawMover,
    stock: *mut RawStock,
    lease: Lease,
    remote_datacenters: Items<Items<Key>>,
    mode_check: ModeCheck,
    completion: RawCompletion,
) -> u64 {
    let (mover, stock) = (unsafe { FlowMover::received(mover) }, FlowStock(stock));
    let request = Request {
        lease,
        remote_datacenters: unsafe { optionals(&remote_datacenters) },
        mode_check,
    };
    completion.run(async move {
        let inventory = take_inventory(mover, &stock, request).await?;
        stock.receive(&inventory);
        Ok(())
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_take(
    mover: *mut RawMover,
    stock: *mut RawStock,
    completion: RawCompletion,
) -> u64 {
    let mover = unsafe { FlowMover::received(mover) };
    let roster = take_roster(mover, FlowStock(stock));
    completion.run(roster.map_ok(|version| version.0 as u64))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_sources_find(
    mover: *mut RawMover,
    keys: Span,
    context: *mut c_void,
    completion: RawCompletion,
) -> u64 {
    let (mover, keys) = unsafe { (FlowMover::received(mover), keys.to_range()) };
    completion.run(sources(mover, keys).map_ok(move |found| {
        let servers: Vec<Id> = found.servers.into_iter().collect();
        let (servers, complete) = (
            Items::from(servers.as_slice()),
            Items::from(found.complete.as_slice()),
        );
        unsafe { crustacean_sources_receive(context, servers, complete) };
    }))
}

fn receive_locations(context: *mut c_void, found: &[Location<FlowServer>]) {
    let servers: Vec<Vec<*mut RawServer>> = found
        .iter()
        .map(|location| location.servers.iter().map(FlowServer::raw).collect())
        .collect();
    let locations: Vec<RawLocation> = found
        .iter()
        .zip(&servers)
        .map(|(location, servers)| RawLocation {
            keys: Span::from(&location.keys),
            servers: Items::from(servers.as_slice()),
        })
        .collect();
    unsafe { crustacean_locations_receive(context, Items::from(locations.as_slice())) };
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_locations_find(
    mover: *mut RawMover,
    keys: Span,
    context: *mut c_void,
    completion: RawCompletion,
) -> u64 {
    let (mover, keys) = unsafe { (FlowMover::received(mover), keys.to_range()) };
    let found = locations(mover, keys);
    completion.run(found.map_ok(move |found| receive_locations(context, &found)))
}

#[repr(C)]
pub struct RawReplication {
    primary: Items<Items<Key>>,
    remote: Items<Items<Key>>,
    regions: i32,
    team_size: i32,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_replicas_update(
    mover: *mut RawMover,
    wanted: &RawReplication,
    completion: RawCompletion,
) -> u64 {
    let mover = unsafe { FlowMover::received(mover) };
    let wanted = Replication {
        primary: unsafe { optionals(&wanted.primary) },
        remote: unsafe { optionals(&wanted.remote) },
        regions: wanted.regions,
        team_size: wanted.team_size,
    };
    completion.run(update_replicas(mover, wanted))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_replicas_claim(
    mover: *mut RawMover,
    datacenter: Items<Key>,
    team_size: i32,
    completion: RawCompletion,
) -> u64 {
    let mover = unsafe { FlowMover::received(mover) };
    let claimed = claim_replicas(mover, unsafe { optional(&datacenter) }, team_size);
    completion.run(claimed.map_ok(|known| known as u64))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_distribution_wait(
    mover: *mut RawMover,
    completion: RawCompletion,
) -> u64 {
    completion.run(wait_until_enabled(unsafe { FlowMover::received(mover) }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_distribution_activity(
    mover: *mut RawMover,
    completion: RawCompletion,
) -> u64 {
    let found = current_activity(unsafe { FlowMover::received(mover) });
    completion.run(found.map_ok(|activity| activity as u64))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_lease_poll(
    mover: *mut RawMover,
    lease: Lease,
    completion: RawCompletion,
) -> u64 {
    completion.run(poll_lease(unsafe { FlowMover::received(mover) }, lease))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rebalance_ignored(
    mover: *mut RawMover,
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, Key),
    completion: RawCompletion,
) -> u64 {
    let found = rebalance_ignored(unsafe { FlowMover::received(mover) });
    completion.run(found.map_ok(move |value| {
        value
            .iter()
            .for_each(|value| visit(context, Items::from(value.as_ref())));
    }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_print_signal(
    mover: *mut RawMover,
    completion: RawCompletion,
) -> u64 {
    completion.run(await_print_signal(unsafe { FlowMover::received(mover) }))
}
