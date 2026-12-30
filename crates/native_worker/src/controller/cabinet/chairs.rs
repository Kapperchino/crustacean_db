use std::{marker::PhantomData, rc::Rc};

use crustacean_cluster_controller::{
    office::Mandate,
    registration::{Arrival, Residence},
    singletons::Office,
    worker::WorkerId,
};
use crustacean_runtime::{event::Event, host::Host};
use crustacean_wire::{
    interface::{database_info::ServerDbInfo, worker::RegisterWorkerRequest},
    uid::Uid,
};

use super::posts::{
    BlobManager, BlobMigrator, ConsistencyScan, DataDistributor, Dossier, EncryptKeyProxy, Journal,
    Post, Ratekeeper,
};
use crate::controller::court::{Court, Process, attribute, printed};

struct Seated<P>(PhantomData<P>);

pub trait Chair {
    fn journal(&self) -> &'static Journal;
    fn holder(&self, news: &ServerDbInfo) -> Option<Dossier>;
    fn newcomer(&self, request: &RegisterWorkerRequest) -> Option<Dossier>;
    fn halt(&self, court: &Rc<Court>, dossier: Dossier);
    fn seat(&self, court: &Rc<Court>, request: &RegisterWorkerRequest);
    fn office(&self) -> Office;

    fn halt_holder(&self, court: &Rc<Court>) {
        let holder = self.holder(&court.news.get().0).into_iter();
        holder.for_each(|holder| self.halt(court, holder));
    }

    fn recall(&self, court: &Court) {
        court.last_recruitment.set(court.host().now());
        court.seats.at(self.office()).mandate.set(Mandate::Replace);
    }

    fn arrival(&self, court: &Court, request: &RegisterWorkerRequest) -> Option<Arrival> {
        let newcomer = self.newcomer(request)?;
        let own = attribute(&court.household.locality, b"dcid");
        let theirs = attribute(&request.worker.locality, b"dcid");
        let known = |id: Uid| WorkerId([id.first, id.second]);
        let holder = self.holder(&court.news.get().0);
        Some(Arrival {
            newcomer: known(newcomer.id),
            residence: match own == theirs {
                true => Residence::Home,
                false => Residence::Abroad,
            },
            recruit: court.seats.at(self.office()).recruit.get().map(known),
            incumbent: holder.map(|holder| known(holder.id)),
        })
    }

    fn describe(
        &self,
        court: &Court,
        event: Event,
        halted: Uid,
        request: &RegisterWorkerRequest,
    ) -> Event {
        let recruit = court.seats.at(self.office()).recruit.get();
        let home = |process: Process| printed(process);
        event
            .detail(self.journal().abbreviation, halted.abbreviated())
            .detail(c"DcID", home(attribute(&court.household.locality, b"dcid")))
            .detail(
                c"ReqDcID",
                home(attribute(&request.worker.locality, b"dcid")),
            )
            .detail(
                self.journal().recruiting,
                recruit.unwrap_or_default().abbreviated(),
            )
    }

    fn turn_away(&self, court: &Rc<Court>, request: &RegisterWorkerRequest) {
        let newcomer = self.newcomer(request).into_iter();
        newcomer.for_each(|newcomer| {
            let refused = Event::info(self.journal().turned_away);
            let refused = self.describe(court, refused, newcomer.id, request);
            court.voice().report(refused);
            self.halt(court, newcomer);
        });
    }

    fn announce(&self, court: &Court, request: &RegisterWorkerRequest) {
        let newcomer = self.newcomer(request).into_iter();
        newcomer.for_each(|newcomer| {
            let registered = Event::info(self.journal().registered);
            let id = newcomer.id.abbreviated();
            court
                .voice()
                .report(registered.detail(self.journal().abbreviation, id));
        });
    }

    fn dismiss_holder(&self, court: &Rc<Court>, request: &RegisterWorkerRequest) {
        let holder = self.holder(&court.news.get().0);
        let holder = holder.filter(|holder| court.knows(&holder.locality));
        holder.into_iter().for_each(|holder| {
            let dismissed = Event::info(self.journal().previous);
            let dismissed = self.describe(court, dismissed, holder.id, request);
            court.voice().report(dismissed);
            self.halt(court, holder);
        });
    }
}

impl<P: Post> Chair for Seated<P> {
    fn journal(&self) -> &'static Journal {
        &P::JOURNAL
    }

    fn holder(&self, news: &ServerDbInfo) -> Option<Dossier> {
        P::holder(news).map(P::dossier)
    }

    fn newcomer(&self, request: &RegisterWorkerRequest) -> Option<Dossier> {
        P::registering(request).map(P::dossier)
    }

    fn halt(&self, court: &Rc<Court>, dossier: Dossier) {
        if court.knows(&dossier.locality) {
            let halting = P::halt(court.household.network.clone(), dossier, court.id);
            court.seats.at(P::OFFICE).halt(halting);
        }
    }

    fn seat(&self, court: &Rc<Court>, request: &RegisterWorkerRequest) {
        let newcomer = P::registering(request).cloned().into_iter();
        newcomer.for_each(|newcomer| {
            let id = P::dossier(&newcomer).id.abbreviated();
            let seated = Event::info(P::JOURNAL.seated).detail(c"Id", id);
            court.voice().report(seated);
            P::publish(court, Some(newcomer));
        });
    }

    fn office(&self) -> Office {
        P::OFFICE
    }
}

pub fn chair(office: Office) -> &'static dyn Chair {
    match office {
        Office::Ratekeeper => &Seated::<Ratekeeper>(PhantomData),
        Office::DataDistributor => &Seated::<DataDistributor>(PhantomData),
        Office::BlobManager => &Seated::<BlobManager>(PhantomData),
        Office::BlobMigrator => &Seated::<BlobMigrator>(PhantomData),
        Office::EncryptKeyProxy => &Seated::<EncryptKeyProxy>(PhantomData),
        Office::ConsistencyScan => &Seated::<ConsistencyScan>(PhantomData),
    }
}

pub fn staff(news: &ServerDbInfo) -> Vec<Process> {
    let logs = news.log_system.log_sets.iter().flat_map(|set| &set.logs);
    let logs = logs.filter_map(|known| known.interface.as_ref());
    let logs = logs.map(|log| attribute(&log.locality, b"processid"));
    let commit_proxies = news.client.commit_proxies.iter();
    let grv_proxies = news.client.grv_proxies.iter();
    let resolvers = news.resolvers.iter();
    logs.chain(commit_proxies.map(|proxy| proxy.process_id.clone()))
        .chain(grv_proxies.map(|proxy| proxy.process_id.clone()))
        .chain(resolvers.map(|resolver| attribute(&resolver.locality, b"processid")))
        .collect()
}
