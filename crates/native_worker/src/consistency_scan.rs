use std::{cell::RefCell, rc::Rc};

use crustacean_consistency::scan::Scan;
use crustacean_native_database::database::NativeDatabase;
use crustacean_native_network::service::{Asked, Inbox};
use crustacean_runtime::{event::Event, fault::Fault, host::Host, priority::Priority};
use crustacean_wire::{
    interface::{
        consistency_scan::ConsistencyScanInterface, recruitment::InitializeConsistencyScanRequest,
    },
    uid::Uid,
};
use crustacean_worker::role::Role;
use futures::FutureExt;

use crate::{
    doors::Doors,
    employment::Post,
    household::Household,
    scan_world::{NativeCluster, ScanDesk},
    voice::Voice,
};

struct Seat(Rc<Household>);

impl Drop for Seat {
    fn drop(&mut self) {
        self.0.consistency_scan.set(None);
    }
}

fn open(doors: &Doors, id: Uid) -> (ConsistencyScanInterface, ScanDesk) {
    let network = &doors.0.network;
    let failure = Inbox::open(network, Priority::DEFAULT_ENDPOINT);
    let halts = Inbox::open(network, Priority::DEFAULT_ENDPOINT);
    let interface = ConsistencyScanInterface {
        wait_failure: doors.at(failure.token()),
        halt: doors.at(halts.token()),
        locality: doors.0.locality.clone(),
        id,
    };
    let desk = ScanDesk {
        voice: Voice {
            host: doors.0.host().clone(),
            id,
        },
        halts: Rc::new(halts),
        failure: RefCell::new(Some(failure)),
    };
    (interface, desk)
}

async fn compare(household: Rc<Household>, desk: ScanDesk) -> Result<(), Fault> {
    let _seat = Seat(household.clone());
    let database =
        NativeDatabase::open_for_server(&household.network, household.cluster_file.clone())?;
    let voice = desk.voice.clone();
    let cluster = NativeCluster {
        voice: voice.clone(),
        database: database.clone(),
    };
    let outcome = Scan::new(voice, cluster, desk).serve().await;
    database.close();
    outcome
}

pub fn recruit(doors: &Doors, asked: Asked<InitializeConsistencyScanRequest>) {
    let Asked { request, caller } = asked;
    let household = doors.0.clone();
    let seated = household.consistency_scan.get();
    let interface = seated.unwrap_or_else(|| {
        let (interface, desk) = open(doors, request.id);
        let post = Post {
            role: Role::ConsistencyScan,
            id: request.id,
        };
        post.begin(&household);
        let host = household.host();
        post.show(host, "recruited.waitFailure", &interface.wait_failure);
        post.show(host, "recruited.haltConsistencyScan", &interface.halt);
        household.consistency_scan.set(Some(interface.clone()));
        let work = compare(household.clone(), desk);
        post.employ(&household, work.boxed_local());
        interface
    });
    let received = Event::info(c"ConsistencyScanReceived")
        .about([request.id.first, request.id.second])
        .detail(c"ConsistencyScanId", interface.id.abbreviated());
    household.host().report(received);
    caller.answer(Ok(interface));
}
