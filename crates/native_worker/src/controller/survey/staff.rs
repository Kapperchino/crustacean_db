use std::{collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_core::address::{Address, Contact};
use crustacean_inspection::correspondence::Subject;
use crustacean_native_network::station::Native;
use crustacean_wire::{
    address::RequestStream,
    interface::{common::LocalityData, database_info::ServerDbInfo, worker::WorkerDetails},
    uid::Uid,
};

use super::clerk::Informant;
use crate::controller::court::Court;

pub struct Colleague {
    pub details: WorkerDetails,
    pub contact: Contact,
    pub issues: Vec<Bytes>,
}

pub struct Staff {
    pub news: Rc<ServerDbInfo>,
    pub colleagues: Vec<Colleague>,
    places: BTreeMap<Address, usize>,
    station: Native,
}

pub fn text(address: Address) -> Bytes {
    address.to_string().into()
}

impl Colleague {
    pub fn address(&self) -> Address {
        self.contact.primary
    }

    pub fn locality(&self) -> &LocalityData {
        &self.details.worker.locality
    }
}

impl Staff {
    pub fn of(court: &Court) -> Self {
        let station = court.host().clone();
        let roll = court.roll.borrow();
        let colleagues: Vec<Colleague> = roll
            .values()
            .map(|enrolled| Colleague {
                details: enrolled.details.clone(),
                contact: station.place(&enrolled.details.worker.log).contact,
                issues: enrolled.issues.clone(),
            })
            .collect();
        let places = colleagues.iter().enumerate();
        Self {
            news: court.news.get().0,
            places: places
                .map(|(index, colleague)| (colleague.address(), index))
                .collect(),
            colleagues,
            station,
        }
    }

    pub fn address(&self, stream: &RequestStream) -> Address {
        self.station.place(stream).contact.primary
    }

    pub fn at(&self, address: Address) -> Option<&Colleague> {
        let index = self.places.get(&address)?;
        self.colleagues.get(*index)
    }

    fn informed_by(&self, colleague: &Colleague) -> Informant {
        let stream = &colleague.details.worker.event_log;
        Some(self.station.place(stream))
    }

    pub fn informant(&self, stream: &RequestStream) -> Informant {
        let colleague = self.at(self.address(stream))?;
        self.informed_by(colleague)
    }

    pub fn everyone(&self) -> Vec<Informant> {
        let colleagues = self.colleagues.iter();
        colleagues
            .map(|colleague| self.informed_by(colleague))
            .collect()
    }

    pub fn subject(&self, stream: &RequestStream, id: Uid) -> Subject<Informant> {
        Subject {
            worker: self.informant(stream),
            id: id.to_string(),
        }
    }
}
