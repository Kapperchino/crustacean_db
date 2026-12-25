use std::{ffi::c_void, ptr::NonNull};

use crustacean_core::{
    address::{Address, Contact},
    tag::Locality,
};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_worker::{
    neighborhood::{Abode, Home, Neighborhood, Quarter, Reach, Resident, Site, anyone_at},
    peer_health::{
        Bearings, ClosedPeers, Controller, Latencies, Limits, Outlook, Peer, Recovery, Report,
        Round, Scrutiny, Slowness, watched,
    },
};

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Items, completed, flagged},
    warden::{RawAddress, RawContact},
};

const HOST: FlowHost = FlowHost { id: [0; 2] };

type Receive = extern "C-unwind" fn(*mut c_void, &RawRound);

unsafe extern "C-unwind" {
    fn crustacean_worker_door_contact(door: *const c_void) -> RawContact;
    fn crustacean_worker_outlook_bearings(outlook: *const c_void) -> RawBearings;
    fn crustacean_worker_outlook_survey(
        outlook: *const c_void,
        receiver: *mut c_void,
        receive: Receive,
    ) -> i32;
    fn crustacean_worker_outlook_send(
        outlook: *const c_void,
        degraded: Items<RawAddress>,
        disconnected: Items<RawAddress>,
        recovered: Items<RawAddress>,
    );
    fn crustacean_worker_outlook_changed(outlook: *const c_void) -> *mut RawOperation;
    fn crustacean_worker_outlook_destroy(outlook: *mut c_void);
}

#[repr(C)]
struct RawBearings {
    recovery_state: i32,
    extensive: i32,
    controller_known: i32,
}

impl From<RawBearings> for Bearings {
    fn from(raw: RawBearings) -> Self {
        Self {
            recovery: Recovery::from(raw.recovery_state),
            scrutiny: flagged(raw.extensive, Scrutiny::Extensive, Scrutiny::Usual),
            controller: flagged(raw.controller_known, Controller::Known, Controller::Unknown),
        }
    }
}

struct Door(*const c_void);

impl Abode for Door {
    fn contact(&self) -> Contact {
        Contact::from(&unsafe { crustacean_worker_door_contact(self.0) })
    }
}

#[repr(C)]
pub struct RawResident {
    door: *const c_void,
    post: i32,
    in_master_data_center: i32,
    is_local: i32,
    locality: i32,
}

impl From<&RawResident> for Resident<Door> {
    fn from(raw: &RawResident) -> Self {
        let door = Door(raw.door);
        let site = Site {
            home: flagged(
                raw.in_master_data_center,
                Home::MasterDataCenter,
                Home::Elsewhere,
            ),
            reach: flagged(raw.is_local, Reach::Local, Reach::Remote),
            locality: Locality(raw.locality as i8),
        };
        match raw.post {
            0 => Self::Master(door),
            1 => Self::Proxy(door),
            2 => Self::Resolver(door),
            3 => Self::Singleton(door),
            4 => Self::Log(door, site),
            _ => Self::Router(door, site),
        }
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
struct RawPeer {
    address: RawAddress,
    last_logged: f64,
    last_connected: f64,
    timeouts: i32,
    failed_connections: i32,
    samples: u64,
    least: f64,
    most: f64,
    mean: f64,
    median: f64,
    near: f64,
    satellite: f64,
}

impl From<RawPeer> for Peer {
    fn from(raw: RawPeer) -> Self {
        Self {
            address: raw.address.into(),
            last_logged: raw.last_logged,
            last_connected: raw.last_connected,
            timeouts: raw.timeouts,
            failed_connections: raw.failed_connections,
            latencies: Latencies {
                samples: raw.samples,
                least: raw.least,
                most: raw.most,
                mean: raw.mean,
                median: raw.median,
                near: raw.near,
                satellite: raw.satellite,
            },
        }
    }
}

#[repr(C)]
struct RawRound {
    worker: RawContact,
    residents: Items<RawResident>,
    peers: Items<RawPeer>,
    closed: Items<RawAddress>,
}

struct Survey {
    worker: Contact,
    neighborhood: Neighborhood,
    peers: Vec<Peer>,
    closed: Vec<Address>,
}

unsafe fn residents(raw: &Items<RawResident>) -> impl Iterator<Item = Resident<Door>> {
    unsafe { raw.as_slice() }.iter().map(Resident::from)
}

extern "C-unwind" fn take_survey(receiver: *mut c_void, raw: &RawRound) {
    let receiver = unsafe { &mut *receiver.cast::<Option<Survey>>() };
    let peers = unsafe { raw.peers.as_slice() }.iter().copied();
    let closed = unsafe { raw.closed.as_slice() }.iter().copied();
    *receiver = Some(Survey {
        worker: Contact::from(&raw.worker),
        neighborhood: unsafe { residents(&raw.residents) }.collect(),
        peers: peers.map(Peer::from).collect(),
        closed: closed.map(Address::from).collect(),
    });
}

struct FlowOutlook(NonNull<c_void>);

impl Drop for FlowOutlook {
    fn drop(&mut self) {
        unsafe { crustacean_worker_outlook_destroy(self.0.as_ptr()) };
    }
}

impl Outlook for FlowOutlook {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &HOST
    }

    fn bearings(&self) -> Bearings {
        unsafe { crustacean_worker_outlook_bearings(self.0.as_ptr()) }.into()
    }

    fn round(&self) -> Result<Round, Fault> {
        let mut survey: Option<Survey> = None;
        let receiver = (&raw mut survey).cast();
        completed(unsafe {
            crustacean_worker_outlook_survey(self.0.as_ptr(), receiver, take_survey)
        })?;
        let Survey {
            worker,
            neighborhood,
            peers,
            closed,
        } = survey.ok_or_else(|| Fault::violated("a worker always surveys its peers"))?;
        Ok(Round {
            worker,
            bearings: self.bearings(),
            neighborhood,
            peers,
            closed,
        })
    }

    fn send(&self, report: &Report) {
        let raw = |addresses: &[Address]| -> Vec<RawAddress> {
            addresses.iter().copied().map(RawAddress::from).collect()
        };
        let degraded = raw(&report.degraded);
        let disconnected = raw(&report.disconnected);
        let recovered = raw(&report.recovered);
        unsafe {
            crustacean_worker_outlook_send(
                self.0.as_ptr(),
                Items::from(degraded.as_slice()),
                Items::from(disconnected.as_slice()),
                Items::from(recovered.as_slice()),
            )
        };
    }

    fn changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_worker_outlook_changed(self.0.as_ptr()) })
    }
}

#[repr(C)]
pub struct RawLimits {
    interval: f64,
    timeout_share: f64,
    near_percentile: f64,
    near_latency: f64,
    satellite_percentile: f64,
    satellite_latency: f64,
    samples: i32,
    failed_connections: i32,
    reports_closed_peers: i32,
}

impl From<&RawLimits> for Limits {
    fn from(raw: &RawLimits) -> Self {
        Self {
            interval: raw.interval,
            samples: u64::from(raw.samples.unsigned_abs()),
            failed_connections: raw.failed_connections,
            timeout_share: raw.timeout_share,
            near: Slowness {
                percentile: raw.near_percentile,
                latency: raw.near_latency,
            },
            satellite: Slowness {
                percentile: raw.satellite_percentile,
                latency: raw.satellite_latency,
            },
            closed_peers: flagged(
                raw.reports_closed_peers,
                ClosedPeers::Reported,
                ClosedPeers::Ignored,
            ),
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_watch_peers(
    outlook: NonNull<c_void>,
    limits: &RawLimits,
    completion: RawCompletion,
) -> u64 {
    completion.run(watched(FlowOutlook(outlook), limits.into()))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_worker_lives_in(
    inhabitants: Items<RawResident>,
    address: &RawAddress,
    quarter: i32,
) -> i32 {
    let quarter = match quarter {
        0 => Quarter::Primary,
        1 => Quarter::Satellite,
        2 => Quarter::Remote,
        _ => Quarter::RemoteRouters,
    };
    let residents = unsafe { residents(&inhabitants) };
    i32::from(anyone_at(&Address::from(*address), quarter, residents))
}
