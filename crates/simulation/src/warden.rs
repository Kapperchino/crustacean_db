use std::{cell::RefCell, ffi::c_void, rc::Rc};

use crustacean_cluster_controller::{
    address::{Address, Contact, Ip, Origin, Servers},
    configuration::Extent,
    degradation::{
        Authority, Complainers, Limits, RouterWatch, SatelliteWatch, Surroundings,
        TransactionSystem, Warden,
    },
    grievance::HealthReport,
    health_monitor::{Briefing, HealthMonitor, Rounds, Station},
    incumbents::RemoteHealth,
    scene::Patience,
    worker::Candidacy,
};

use crustacean_runtime::fault::Fault;

use crate::{
    flow::RawCompletion,
    host::FlowHost,
    memory::{Items, amount, completed, flagged},
    queue::shared,
};
use crustacean_exported::exported;

type SharedWarden = RefCell<Warden>;

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawAddress {
    flags: u16,
    port: u16,
    family: i32,
    four: u32,
    six: [u8; 16],
    from_hostname: i32,
}

#[repr(C)]
pub struct RawContact {
    primary: RawAddress,
    secondary: RawAddress,
    has_secondary: i32,
}

#[repr(C)]
pub struct RawHealthReport {
    worker: RawAddress,
    degraded: Items<RawAddress>,
    disconnected: Items<RawAddress>,
    recovered: Items<RawAddress>,
}

#[repr(C)]
pub struct RawSurroundings {
    core: Items<RawAddress>,
    satellite_logs: Items<RawAddress>,
    remote_routers: Items<RawAddress>,
    satellites: Items<RawAddress>,
    remote: Items<RawAddress>,
    usable_regions: i32,
    controller_withdrawn: i32,
}

#[repr(C)]
struct RawLimits {
    complaint_lifetime: f64,
    minimum_age: f64,
    recovery_window: f64,
    up_time: f64,
    fewest_complainers: i32,
    most_complainers: i32,
    watch_satellites: i32,
    satellite_complainers: i32,
    satellite_servers: i32,
    watch_routers: i32,
    exclusions: i32,
    fewest_for_failover: i32,
    most_for_failover: i32,
    recoveries: i32,
    dismiss_excluded: i32,
    recover: i32,
    fail_over: i32,
}

#[repr(C)]
pub struct RawBriefing {
    surroundings: RawSurroundings,
    limits: RawLimits,
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawStation {
    context: *mut c_void,
    patient: extern "C-unwind" fn(*mut c_void) -> i32,
    brief: extern "C-unwind" fn(
        *mut c_void,
        *mut c_void,
        extern "C-unwind" fn(*mut c_void, &RawBriefing),
    ),
    reconsider: extern "C-unwind" fn(*mut c_void),
    force_recovery: extern "C-unwind" fn(*mut c_void),
    fail_over: extern "C-unwind" fn(*mut c_void) -> i32,
}

#[repr(C)]
pub struct RawRounds {
    workers: f64,
    remote_delay: f64,
    remote: f64,
    laps: i32,
}

impl From<RawAddress> for Address {
    fn from(raw: RawAddress) -> Self {
        Self {
            flags: raw.flags,
            ip: match raw.family {
                4 => Ip::Four(raw.four),
                _ => Ip::Six(raw.six),
            },
            port: raw.port,
            origin: flagged(raw.from_hostname, Origin::Hostname, Origin::Literal),
        }
    }
}

impl From<Address> for RawAddress {
    fn from(address: Address) -> Self {
        let (family, four, six) = match address.ip {
            Ip::Four(bits) => (4, bits, [0; 16]),
            Ip::Six(octets) => (6, 0, octets),
        };
        Self {
            flags: address.flags,
            port: address.port,
            family,
            four,
            six,
            from_hostname: i32::from(address.origin == Origin::Hostname),
        }
    }
}

impl From<Contact> for RawContact {
    fn from(contact: Contact) -> Self {
        Self {
            primary: contact.primary.into(),
            secondary: contact.secondary.unwrap_or(contact.primary).into(),
            has_secondary: i32::from(contact.secondary.is_some()),
        }
    }
}

impl From<&RawContact> for Contact {
    fn from(raw: &RawContact) -> Self {
        Self {
            primary: raw.primary.into(),
            secondary: (raw.has_secondary != 0).then(|| raw.secondary.into()),
        }
    }
}

unsafe fn addresses<C: FromIterator<Address>>(raw: &Items<RawAddress>) -> C {
    let raw = unsafe { raw.as_slice() };
    raw.iter().copied().map(Address::from).collect()
}

impl RawHealthReport {
    unsafe fn report(&self) -> HealthReport {
        HealthReport {
            worker: self.worker.into(),
            degraded: unsafe { addresses(&self.degraded) },
            disconnected: unsafe { addresses(&self.disconnected) },
            recovered: unsafe { addresses(&self.recovered) },
        }
    }
}

impl RawSurroundings {
    unsafe fn surroundings(&self) -> Surroundings {
        Surroundings {
            system: TransactionSystem {
                core: unsafe { addresses(&self.core) },
                satellite_logs: unsafe { addresses(&self.satellite_logs) },
                remote_routers: unsafe { addresses(&self.remote_routers) },
            },
            satellites: unsafe { addresses(&self.satellites) },
            remote: unsafe { addresses(&self.remote) },
            extent: match self.usable_regions {
                2.. => Extent::ManyRegions,
                _ => Extent::OneRegion,
            },
            controller: flagged(
                self.controller_withdrawn,
                Candidacy::Withdrawn,
                Candidacy::Eligible,
            ),
        }
    }
}

impl RawLimits {
    fn limits(&self) -> Limits {
        let satellites = SatelliteWatch::Watched {
            complainers: amount(self.satellite_complainers),
            servers: amount(self.satellite_servers),
        };
        let authority = |flag| flagged(flag, Authority::Act, Authority::Advise);
        Limits {
            complaint_lifetime: self.complaint_lifetime,
            minimum_age: self.minimum_age,
            complainers: amount(self.fewest_complainers)..=amount(self.most_complainers),
            satellites: flagged(self.watch_satellites, satellites, SatelliteWatch::Ignored),
            routers: flagged(
                self.watch_routers,
                RouterWatch::Watched,
                RouterWatch::Ignored,
            ),
            exclusions: amount(self.exclusions),
            failover: amount(self.fewest_for_failover)..=amount(self.most_for_failover),
            recovery_window: self.recovery_window,
            recoveries: amount(self.recoveries),
            excluded: flagged(
                self.dismiss_excluded,
                Complainers::Dismissed,
                Complainers::Trusted,
            ),
            recover: authority(self.recover),
            fail_over: authority(self.fail_over),
            up_time: self.up_time,
        }
    }
}

struct FlowStation {
    host: FlowHost,
    raw: RawStation,
}

extern "C-unwind" fn take_briefing(receiver: *mut c_void, raw: &RawBriefing) {
    let receiver = unsafe { &mut *receiver.cast::<Option<Briefing>>() };
    *receiver = Some(Briefing {
        surroundings: unsafe { raw.surroundings.surroundings() },
        limits: raw.limits.limits(),
    });
}

impl Station for FlowStation {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn patience(&self) -> Patience {
        let patient = (self.raw.patient)(self.raw.context);
        flagged(patient, Patience::Waiting, Patience::Exhausted)
    }

    fn briefing(&self) -> Briefing {
        let mut briefing: Option<Briefing> = None;
        let receiver = (&raw mut briefing).cast();
        (self.raw.brief)(self.raw.context, receiver, take_briefing);
        briefing.expect("the controller always gives a briefing")
    }

    fn reconsider(&self) {
        (self.raw.reconsider)(self.raw.context);
    }

    fn force_recovery(&self) {
        (self.raw.force_recovery)(self.raw.context);
    }

    fn fail_over(&self) -> Result<(), Fault> {
        completed((self.raw.fail_over)(self.raw.context))
    }
}

unsafe fn monitor(
    warden: *const SharedWarden,
    raw: RawStation,
    rounds: &RawRounds,
) -> HealthMonitor<FlowStation> {
    HealthMonitor {
        station: FlowStation {
            host: FlowHost { id: [0, 0] },
            raw,
        },
        warden: unsafe { shared(warden) },
        rounds: Rounds {
            workers: rounds.workers,
            laps: u32::try_from(rounds.laps).unwrap_or(0),
            remote_delay: rounds.remote_delay,
            remote: rounds.remote,
        },
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_warden_create() -> *const SharedWarden {
    Rc::into_raw(Rc::default())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_warden_drop(warden: *const SharedWarden) {
    drop(unsafe { Rc::from_raw(warden) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_warden_record(
    warden: &SharedWarden,
    report: &RawHealthReport,
    now: f64,
) {
    let report = unsafe { report.report() };
    let host = FlowHost { id: [0, 0] };
    warden.borrow_mut().record(&report, now, &host);
}

#[exported]
pub extern "C-unwind" fn crustacean_warden_note_recovery(warden: &SharedWarden, now: f64) {
    warden.borrow_mut().note_recovery(now);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_warden_excludes(
    warden: &SharedWarden,
    server: Items<RawAddress>,
) -> i32 {
    let server: Servers = unsafe { addresses(&server) };
    i32::from(!warden.borrow().excluded().is_disjoint(&server))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_warden_remote_is_healthy(
    warden: &SharedWarden,
    surroundings: &RawSurroundings,
) -> i32 {
    let surroundings = unsafe { surroundings.surroundings() };
    let health = warden.borrow().known_remote_health(&surroundings);
    i32::from(health == RemoteHealth::Healthy)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_warden_watch_workers(
    warden: *const SharedWarden,
    station: RawStation,
    rounds: &RawRounds,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { monitor(warden, station, rounds) }.watch_workers())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_warden_watch_remote(
    warden: *const SharedWarden,
    station: RawStation,
    rounds: &RawRounds,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { monitor(warden, station, rounds) }.watch_remote())
}
