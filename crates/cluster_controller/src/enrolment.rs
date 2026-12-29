use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    registration::{Acquaintance, Arrival, Reception, Record},
    singletons::Office,
};

const OFFICES: [Office; 6] = [
    Office::DataDistributor,
    Office::Ratekeeper,
    Office::BlobManager,
    Office::BlobMigrator,
    Office::EncryptKeyProxy,
    Office::ConsistencyScan,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Purpose {
    Testing,
    Service,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClusterId(pub [u64; 2]);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Allegiance {
    pub worker: Option<ClusterId>,
    pub cluster: Option<ClusterId>,
    pub purpose: Purpose,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Belonging {
    Ours,
    Foreign,
}

impl Allegiance {
    pub fn belonging(self) -> Belonging {
        match (self.worker, self.cluster, self.purpose) {
            (Some(worker), Some(cluster), Purpose::Service) if worker != cluster => {
                Belonging::Foreign
            }
            _ => Belonging::Ours,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Application {
    pub record: Record,
    pub known: Option<Record>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Greeting {
    Welcome,
    Again,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DatabaseInfo {
    Held,
    Wanted,
}

pub trait EnrolmentDesk: 'static {
    fn find_coordinators(&self) -> Operation<()>;
    fn allegiance(&self) -> Allegiance;
    fn refuse(&self);

    fn application(&self) -> Application;
    fn note_incompatible_peers(&self);
    fn greet(&self, greeting: Greeting);
    fn await_better_recruits(&self);
    fn appraise(&self);
    fn note_exclusion(&self);

    fn enter(&self);
    fn renew(&self);
    fn replace_interface(&self);
    fn follow_knobs(&self);
    fn database_info(&self) -> DatabaseInfo;
    fn publish_database_info(&self);
    fn review_requests(&self);

    fn arrival(&self, office: Office) -> Option<Arrival>;
    fn turn_away(&self, office: Office);
    fn announce(&self, office: Office);
    fn dismiss_incumbent(&self, office: Office);
    fn seat(&self, office: Office);

    fn tell_appraisal(&self);
}

pub async fn enrol(desk: impl EnrolmentDesk) -> Result<(), Fault> {
    desk.find_coordinators().await?;
    match desk.allegiance().belonging() {
        Belonging::Foreign => desk.refuse(),
        Belonging::Ours => admit(&desk),
    }
    Ok(())
}

fn admit(desk: &impl EnrolmentDesk) {
    let Application { record, known } = desk.application();
    let acquaintance = record.acquaintance(known);
    desk.note_incompatible_peers();
    match acquaintance {
        Acquaintance::Stranger => {
            desk.greet(Greeting::Welcome);
            desk.await_better_recruits();
        }
        Acquaintance::Successor | Acquaintance::Current | Acquaintance::Outdated => {
            desk.greet(Greeting::Again);
        }
    }
    desk.appraise();
    match acquaintance {
        Acquaintance::Stranger | Acquaintance::Successor | Acquaintance::Current => {
            desk.note_exclusion();
        }
        Acquaintance::Outdated => {}
    }
    match acquaintance {
        Acquaintance::Stranger => {
            desk.enter();
            desk.follow_knobs();
            desk.publish_database_info();
            desk.review_requests();
        }
        Acquaintance::Successor => {
            desk.renew();
            desk.replace_interface();
            keep_informed(desk);
        }
        Acquaintance::Current => {
            desk.renew();
            keep_informed(desk);
        }
        Acquaintance::Outdated => {}
    }
    OFFICES
        .iter()
        .filter_map(|office| desk.arrival(*office).map(|arrival| (*office, arrival)))
        .for_each(|(office, arrival)| receive(desk, office, arrival));
    desk.tell_appraisal();
}

fn keep_informed(desk: &impl EnrolmentDesk) {
    match desk.database_info() {
        DatabaseInfo::Held => {}
        DatabaseInfo::Wanted => desk.publish_database_info(),
    }
    desk.follow_knobs();
    desk.review_requests();
}

fn receive(desk: &impl EnrolmentDesk, office: Office, arrival: Arrival) {
    let reception = arrival.reception();
    match (reception, arrival.recruit) {
        (Reception::TurnedAway, _) => desk.turn_away(office),
        (_, None) => desk.announce(office),
        (_, Some(_)) => {}
    }
    match reception {
        Reception::Superseding => {
            desk.dismiss_incumbent(office);
            desk.seat(office);
        }
        Reception::Seated => desk.seat(office),
        Reception::TurnedAway | Reception::Expected | Reception::AlreadySeated => {}
    }
}
