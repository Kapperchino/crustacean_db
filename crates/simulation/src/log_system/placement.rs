use std::ffi::c_void;

use crustacean_core::tag::{Locality, Tag};
use crustacean_exported::exported;
use crustacean_log_system::{
    placement::{Placement, Realm},
    policy::Policy,
    roster::Attributes,
    satellite::{SatelliteTeams, TagCounts},
};
use crustacean_runtime::host::Host;

use crate::{host::FlowHost, memory::Items};

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawTag([u8; Tag::ENCODED_SIZE]);

impl From<RawTag> for Tag {
    fn from(RawTag(encoded): RawTag) -> Self {
        Self::from(encoded)
    }
}

impl From<Tag> for RawTag {
    fn from(tag: Tag) -> Self {
        Self(tag.encoded())
    }
}

const HOST: FlowHost = FlowHost { id: [0, 0] };

pub fn draw(limit: usize) -> usize {
    HOST.between(0..limit as i64) as usize
}

#[repr(C)]
pub struct RawAttribute {
    server: u32,
    present: i32,
    name: Items<u8>,
    value: Items<u8>,
}

#[repr(C)]
pub struct Servers {
    policy: Items<u8>,
    count: usize,
    attributes: Items<RawAttribute>,
}

impl Servers {
    unsafe fn policy(&self) -> Policy {
        Policy::decode(&mut unsafe { self.policy.as_slice() }).expect("the policy is well formed")
    }

    unsafe fn attributes(&self) -> Vec<Attributes> {
        let none = vec![Attributes::default(); self.count];
        unsafe { self.attributes.as_slice() }
            .iter()
            .fold(none, |mut servers, attribute| {
                let value = (attribute.present != 0).then(|| unsafe { attribute.value.to_bytes() });
                let name = unsafe { attribute.name.to_bytes() };
                servers[attribute.server as usize].set(name, value);
                servers
            })
    }
}

#[repr(C)]
pub struct RawTagCounts {
    routers: i32,
    old_routers: i32,
    transaction_state: i32,
    old_transaction_state: i32,
}

impl From<RawTagCounts> for TagCounts {
    fn from(counts: RawTagCounts) -> Self {
        Self {
            routers: counts.routers as usize,
            old_routers: counts.old_routers as usize,
            transaction_state: counts.transaction_state as usize,
            old_transaction_state: counts.old_transaction_state as usize,
        }
    }
}

pub struct Located {
    pub placement: Placement,
    found: Vec<i32>,
}

impl Located {
    pub fn is_enough(&mut self, servers: &[usize]) -> bool {
        self.placement.is_enough(servers, &mut draw)
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_placement_create(
    locality: i8,
    servers: Servers,
    teams: Items<Items<i32>>,
) -> *mut Located {
    let teams: SatelliteTeams = unsafe { teams.as_slice() }
        .iter()
        .map(|team| {
            let members = unsafe { team.as_slice() }.iter();
            members.map(|server| *server as usize).collect::<Vec<_>>()
        })
        .collect();
    let placement = unsafe {
        Placement::new(
            Realm::new(Locality(locality), teams),
            servers.policy(),
            &servers.attributes(),
        )
    };
    Box::into_raw(Box::new(Located {
        placement,
        found: Vec::new(),
    }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_placement_destroy(located: *mut Located) {
    drop(unsafe { Box::from_raw(located) });
}

#[exported]
pub extern "C-unwind" fn crustacean_placement_preferred(located: &Located, tag: RawTag) -> i32 {
    located.placement.preferred(Tag::from(tag)) as i32
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_placement_locate(
    located: &mut Located,
    tags: Items<RawTag>,
) -> Items<i32> {
    let tags = unsafe { tags.as_slice() }.iter().copied().map(Tag::from);
    let servers = located.placement.servers_for(tags, &mut draw);
    located.found.clear();
    located
        .found
        .extend(servers.into_iter().map(|server| server as i32));
    Items::from(located.found.as_slice())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_placement_is_enough(
    located: &mut Located,
    servers: Items<i32>,
) -> i32 {
    let servers: Vec<usize> = unsafe { servers.as_slice() }
        .iter()
        .map(|server| *server as usize)
        .collect();
    i32::from(located.is_enough(&servers))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_satellites_balance(
    servers: Servers,
    counts: RawTagCounts,
    context: *mut c_void,
    emit: extern "C-unwind" fn(*mut c_void, usize, i32),
) {
    let (policy, attributes) = unsafe { (servers.policy(), servers.attributes()) };
    let teams = SatelliteTeams::balanced(&policy, &attributes, counts.into(), &mut draw);
    teams.report_balance(&attributes, &HOST);
    teams.iter().enumerate().for_each(|(slot, team)| {
        team.iter()
            .for_each(|server| emit(context, slot, *server as i32));
    });
}
