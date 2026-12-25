use crustacean_exported::exported;
use std::{ffi::c_void, rc::Rc};

use crustacean_consistency::{
    cluster::{Holding, ServerId},
    examination::{Itinerary, Reach, Round, Share, Twins, examine},
    halt::Halt,
    inspection::{Activity, Inspection, Strictness},
    locate::locate,
    pace::Quota,
    page::Row,
    replicas::Replication,
    scan::{Dismissal, Post, Scan},
    survey::survey,
};
use crustacean_core::version::Version;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    cluster::{FlowCluster, FlowServer, RawCluster, RawHolding, RawRow, RawServer, server_id},
    flow::{Delivery, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    inquiry::RawId,
    memory::{Items, Span},
};

type RawPost = c_void;
type RawDismissal = c_void;
type RawPromise = c_void;

#[repr(C)]
pub struct RawTerms {
    success: *mut u8,
    quiet: i32,
    strict: i32,
}

#[repr(C)]
pub struct RawRound {
    locations: Items<RawRow>,
    progress: Items<u8>,
    ceiling: i64,
    target_interval: i64,
    previous_bytes: i64,
    team_size: i64,
    regions: i64,
    client: i64,
    clients: i64,
    sample_factor: i64,
    seed: i64,
    distributed: i32,
    shuffled: i32,
    restart: i32,
    twins: i32,
}

impl RawRound {
    unsafe fn to_round(&self) -> Round {
        let locations = unsafe { self.locations.as_slice() };
        Round {
            locations: locations
                .iter()
                .map(|row| unsafe { row.to_row() })
                .collect(),
            quota: Quota {
                ceiling: self.ceiling,
                target_interval: self.target_interval,
                previous_bytes: self.previous_bytes,
            },
            replication: Replication {
                team_size: self.team_size,
                regions: self.regions,
            },
            share: Share {
                client: self.client as usize,
                clients: self.clients as usize,
                reach: match self.distributed {
                    0 => Reach::Alone,
                    _ => Reach::Distributed,
                },
                sample_factor: self.sample_factor as usize,
            },
            itinerary: match (self.shuffled, self.restart) {
                (0, 0) => Itinerary::ResumedAt(unsafe { self.progress.to_bytes() }),
                (0, _) => Itinerary::InKeyOrder,
                _ => Itinerary::Shuffled(self.seed),
            },
            twins: match self.twins {
                0 => Twins::Ignored,
                _ => Twins::Included,
            },
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_scan_holdings_send(promise: *mut RawPromise, holdings: Items<RawHolding>);
    fn crustacean_scan_holdings_drop(promise: *mut RawPromise);
    fn crustacean_scan_locations_send(promise: *mut RawPromise, locations: Items<RawRow>);
    fn crustacean_scan_locations_drop(promise: *mut RawPromise);
    fn crustacean_scan_post_drop(post: *mut RawPost);
    fn crustacean_scan_post_companions(post: *const RawPost) -> *mut RawOperation;
    fn crustacean_scan_post_next(post: *const RawPost) -> *mut RawOperation;
    fn crustacean_scan_dismissal_requester(dismissal: *const RawDismissal) -> RawId;
    fn crustacean_scan_dismissal_acknowledge(dismissal: *const RawDismissal);
    fn crustacean_scan_dismissal_drop(dismissal: *mut RawDismissal);
}

struct FlowDismissal(*mut RawDismissal);

impl Dismissal for FlowDismissal {
    fn requester(&self) -> ServerId {
        server_id(unsafe { crustacean_scan_dismissal_requester(self.0) })
    }

    fn acknowledge(self) {
        unsafe { crustacean_scan_dismissal_acknowledge(self.0) };
    }
}

impl Drop for FlowDismissal {
    fn drop(&mut self) {
        unsafe { crustacean_scan_dismissal_drop(self.0) };
    }
}

struct FlowPost(*mut RawPost);

impl Post for FlowPost {
    type Dismissal = FlowDismissal;

    fn companions(&self) -> Operation<()> {
        finished(unsafe { crustacean_scan_post_companions(self.0) })
    }

    fn next_dismissal(&self) -> Operation<FlowDismissal> {
        started(unsafe { crustacean_scan_post_next(self.0) })
            .map_ok(|dismissal| FlowDismissal(dismissal as *mut RawDismissal))
            .boxed_local()
    }
}

impl Drop for FlowPost {
    fn drop(&mut self) {
        unsafe { crustacean_scan_post_drop(self.0) };
    }
}

struct HoldingsPromise(*mut RawPromise);

impl HoldingsPromise {
    fn send(&self, holdings: &[Holding<FlowServer>]) {
        let servers: Vec<Vec<*const RawServer>> = holdings
            .iter()
            .map(|holding| FlowCluster::pointers(&holding.servers))
            .collect();
        let holdings: Vec<RawHolding> = holdings
            .iter()
            .zip(&servers)
            .map(|(holding, servers)| RawHolding {
                range: Span::from(&holding.range),
                servers: Items::from(servers.as_slice()),
            })
            .collect();
        unsafe { crustacean_scan_holdings_send(self.0, Items::from(holdings.as_slice())) };
    }
}

impl Drop for HoldingsPromise {
    fn drop(&mut self) {
        unsafe { crustacean_scan_holdings_drop(self.0) };
    }
}

struct LocationsPromise(*mut RawPromise);

impl LocationsPromise {
    fn send(&self, locations: &[Row]) {
        let locations: Vec<RawRow> = locations.iter().map(RawRow::from).collect();
        unsafe { crustacean_scan_locations_send(self.0, Items::from(locations.as_slice())) };
    }
}

impl Drop for LocationsPromise {
    fn drop(&mut self) {
        unsafe { crustacean_scan_locations_drop(self.0) };
    }
}

struct ReadVersion(Version);

impl Delivery for ReadVersion {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        self.0.0 as u64
    }
}

enum Verdict {
    Abandoned,
    Completed,
}

impl Verdict {
    fn on<T>(found: Result<T, Halt>, publish: impl FnOnce(T)) -> Result<Self, Fault> {
        match found {
            Ok(found) => {
                publish(found);
                Ok(Self::Completed)
            }
            Err(Halt::Abandoned) => Ok(Self::Abandoned),
            Err(Halt::Failed(fault)) => Err(fault),
        }
    }
}

impl Delivery for Verdict {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        match self {
            Self::Abandoned => 0,
            Self::Completed => 1,
        }
    }
}

fn inspection(cluster: *mut RawCluster, terms: RawTerms) -> Inspection<FlowHost, FlowCluster> {
    Inspection {
        host: FlowHost { id: [0, 0] },
        cluster: FlowCluster::owning(cluster),
        activity: match terms.quiet {
            0 => Activity::Busy,
            _ => Activity::Quiet,
        },
        strictness: match terms.strict {
            0 => Strictness::Warnings,
            _ => Strictness::Errors,
        },
        flaw: Rc::new(move || unsafe { terms.success.write(0) }),
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_scan_version(
    cluster: *mut RawCluster,
    completion: RawCompletion,
) -> u64 {
    let terms = RawTerms {
        success: std::ptr::null_mut(),
        quiet: 0,
        strict: 0,
    };
    let inspection = inspection(cluster, terms);
    completion.run(async move { inspection.version().await.map(ReadVersion) })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_scan_survey(
    cluster: *mut RawCluster,
    terms: RawTerms,
    range: Span,
    promise: *mut RawPromise,
    completion: RawCompletion,
) -> u64 {
    let (inspection, promise) = (inspection(cluster, terms), HoldingsPromise(promise));
    let range = unsafe { range.to_range() };
    completion.run(async move {
        let found = survey(&inspection, &range).await;
        Verdict::on(found, |holdings| promise.send(&holdings))
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_scan_locate(
    cluster: *mut RawCluster,
    terms: RawTerms,
    holdings: Items<RawHolding>,
    promise: *mut RawPromise,
    completion: RawCompletion,
) -> u64 {
    let (inspection, promise) = (inspection(cluster, terms), LocationsPromise(promise));
    let holdings: Vec<Holding<FlowServer>> = unsafe { holdings.as_slice() }
        .iter()
        .map(|holding| unsafe { holding.to_holding() })
        .collect();
    completion.run(async move {
        let found = locate(&inspection, &holdings).await;
        Verdict::on(found, |locations| promise.send(&locations))
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_scan_examine(
    cluster: *mut RawCluster,
    terms: RawTerms,
    round: RawRound,
    bytes_read: *mut i64,
    completion: RawCompletion,
) -> u64 {
    let (inspection, round) = (inspection(cluster, terms), unsafe { round.to_round() });
    completion.run(async move {
        let examined = examine(&inspection, round).await;
        Verdict::on(examined, |bytes| unsafe { bytes_read.write(bytes) })
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_scan_serve(
    cluster: *mut RawCluster,
    post: *mut RawPost,
    id: RawId,
    completion: RawCompletion,
) -> u64 {
    let ServerId(id) = server_id(id);
    let scan = Scan::new(
        FlowHost { id },
        FlowCluster::owning(cluster),
        FlowPost(post),
    );
    completion.run(scan.serve())
}
