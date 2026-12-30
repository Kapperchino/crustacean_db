use std::{collections::BTreeSet, ffi::CStr, rc::Rc};

use crustacean_cluster_controller::{
    docket::{Case, Docket, Kind, clear},
    storage::{Barrier, Hosts, StorageRequest, Urgency},
};
use crustacean_core::{address::Address, error::ErrorCode};
use crustacean_management::exclusion::{Exclusion as Named, covers};
use crustacean_native_network::{service::Asked, socket::wire::ip};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        proxy::Exclusion,
        recruitment::{
            RecruitBlobWorkerReply, RecruitBlobWorkerRequest, RecruitStorageReply,
            RecruitStorageRequest,
        },
    },
    reply::Request,
};

use super::{
    court::{Court, Supplies},
    scene::Picture,
};
use crate::voice::Voice;

pub struct Petition<Q: Request> {
    pub asked: Asked<Q>,
    deadline: f64,
}

struct StorageDocket<'a> {
    court: &'a Rc<Court>,
    voice: Voice,
}

struct BlobDocket<'a> {
    court: &'a Rc<Court>,
    voice: Voice,
}

fn named(exclusions: &[Exclusion]) -> BTreeSet<Named> {
    let exclusions = exclusions.iter().map(|exclusion| Named {
        ip: ip(&exclusion.ip),
        port: u16::try_from(exclusion.port).unwrap_or_default(),
    });
    exclusions.collect()
}

fn barriers(picture: &Picture, exclusions: &[Exclusion]) -> Vec<Barrier> {
    let named = named(exclusions);
    let is_named = |address: Address| covers(&named, &address);
    let contacts = picture.contacts().into_iter();
    contacts
        .map(|contact| {
            let primary = is_named(contact.primary);
            match (primary, contact.secondary.is_some_and(is_named)) {
                (false, false) => Barrier::Open,
                (false, true) => Barrier::SecondaryAddress,
                (true, false) => Barrier::PrimaryAddress,
                (true, true) => Barrier::BothAddresses,
            }
        })
        .collect()
}

pub fn storage_host(
    court: &Rc<Court>,
    request: &RecruitStorageRequest,
) -> Result<RecruitStorageReply, Fault> {
    let picture = Picture::of(court, court.plan.borrow().clone());
    let scene = picture.scene();
    let hosts = Hosts {
        host: court.voice(),
        workforce: &scene.cluster.workforce,
    };
    let zones = request.excluded_machines.iter();
    let data_centers = request.included_datacenters.iter();
    let worker = hosts.storage_host(&StorageRequest {
        excluded_zones: zones.map(|zone| zone.as_deref()).collect(),
        data_centers: data_centers.map(|center| center.as_deref()).collect(),
        barriers: barriers(&picture, &request.excluded_addresses),
        urgency: match request.critical {
            Flag::On => Urgency::Critical,
            Flag::Off => Urgency::Ordinary,
        },
    })?;
    let details = picture.details(worker.index);
    Ok(RecruitStorageReply {
        worker: details.worker.clone(),
        class: details.class.clone(),
    })
}

pub fn blob_host(
    court: &Rc<Court>,
    request: &RecruitBlobWorkerRequest,
) -> Result<RecruitBlobWorkerReply, Fault> {
    let picture = Picture::of(court, court.plan.borrow().clone());
    let scene = picture.scene();
    let hosts = Hosts {
        host: court.voice(),
        workforce: &scene.cluster.workforce,
    };
    let barriers = barriers(&picture, &request.excluded_addresses);
    let home = scene.cluster.controller.data_center;
    let details = picture.details(hosts.blob_host(home, &barriers)?.index);
    Ok(RecruitBlobWorkerReply {
        worker: details.worker.clone(),
        class: details.class.clone(),
    })
}

impl<Q: Request> Petition<Q> {
    pub fn until(deadline: f64, asked: Asked<Q>) -> Self {
        Self { asked, deadline }
    }
}

fn postponed(kind: &'static CStr, index: usize, fault: Fault) -> Event {
    Event::new(Severity::Warning, kind)
        .because(fault)
        .once_per_second()
        .detail(c"OutstandingReq", index)
}

impl Docket for StorageDocket<'_> {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn kind(&self) -> Kind {
        Kind::Storage
    }

    fn pending(&self) -> usize {
        self.court.waiting.borrow().storage.len()
    }

    fn case(&self, index: usize) -> Case {
        let waiting = self.court.waiting.borrow();
        let petition = &waiting.storage[index];
        let is_known = self.court.supplies.get() == Supplies::Known;
        match (
            petition.deadline < self.voice.now(),
            is_known,
            petition.asked.request.critical,
        ) {
            (true, _, _) => Case::Expired,
            (false, false, Flag::Off) => Case::Premature,
            (false, _, _) => Case::Open,
        }
    }

    fn expire(&self, _index: usize) {}

    fn grant(&self, index: usize) -> Result<(), Fault> {
        let request = self.court.waiting.borrow().storage[index]
            .asked
            .request
            .clone();
        let reply = storage_host(self.court, &request)?;
        self.court.waiting.borrow_mut().granted_storage = Some(reply);
        Ok(())
    }

    fn postpone(&self, index: usize, fault: Fault) {
        let critical = self.court.waiting.borrow().storage[index]
            .asked
            .request
            .critical;
        let missing = postponed(c"RecruitStorageNotAvailable", index, fault);
        let critical = i64::from(critical == Flag::On);
        self.voice
            .report(missing.detail(c"IsCriticalRecruitment", critical));
    }

    fn strike(&self, index: usize) {
        let mut waiting = self.court.waiting.borrow_mut();
        let petition = waiting.storage.swap_remove(index);
        let granted = waiting.granted_storage.take();
        drop(waiting);
        let reply = granted.ok_or(ErrorCode::TIMED_OUT);
        petition.asked.caller.answer(reply);
    }
}

impl Docket for BlobDocket<'_> {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn kind(&self) -> Kind {
        Kind::BlobWorker
    }

    fn pending(&self) -> usize {
        self.court.waiting.borrow().blob_workers.len()
    }

    fn case(&self, index: usize) -> Case {
        let waiting = self.court.waiting.borrow();
        let is_known = self.court.supplies.get() == Supplies::Known;
        let is_over = waiting.blob_workers[index].deadline < self.voice.now();
        match (is_over, is_known) {
            (true, _) => Case::Expired,
            (false, true) => Case::Open,
            (false, false) => Case::Premature,
        }
    }

    fn expire(&self, _index: usize) {}

    fn grant(&self, index: usize) -> Result<(), Fault> {
        let waiting = self.court.waiting.borrow();
        let request = waiting.blob_workers[index].asked.request.clone();
        drop(waiting);
        let reply = blob_host(self.court, &request)?;
        self.court.waiting.borrow_mut().granted_blob_worker = Some(reply);
        Ok(())
    }

    fn postpone(&self, index: usize, fault: Fault) {
        let missing = postponed(c"RecruitBlobWorkerNotAvailable", index, fault);
        self.voice.report(missing);
    }

    fn strike(&self, index: usize) {
        let mut waiting = self.court.waiting.borrow_mut();
        let petition = waiting.blob_workers.swap_remove(index);
        let granted = waiting.granted_blob_worker.take();
        drop(waiting);
        let reply = granted.ok_or(ErrorCode::TIMED_OUT);
        petition.asked.caller.answer(reply);
    }
}

pub fn clear_storage(court: &Rc<Court>) -> Result<(), Fault> {
    clear(&StorageDocket {
        court,
        voice: court.voice(),
    })
}

pub fn clear_blob_workers(court: &Rc<Court>) -> Result<(), Fault> {
    clear(&BlobDocket {
        court,
        voice: court.voice(),
    })
}
