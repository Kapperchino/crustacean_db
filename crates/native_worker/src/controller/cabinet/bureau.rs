use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_cluster_controller::{
    class::Fitness,
    incumbents::Stage,
    office::{
        Government, Holder, License, Mandate, Master, Milestone, Office, Opening, Patterns, Reply,
        Rhythm, Stewardship,
    },
    roles::{Sharing, Vacancy},
    singletons,
    usage::Usage,
    worker::Reach,
};
use crustacean_knobs::table;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_transport::failure::Endurance;
use crustacean_wire::interface::{
    settings::{EncryptionKind, EncryptionMode},
    worker::WorkerDetails,
};
use futures::{FutureExt, future::pending};

use super::{
    chairs::{chair, staff},
    posts::{
        BlobManager, BlobMigrator, ConsistencyScan, DataDistributor, EncryptKeyProxy, Farewell,
        Order, Pace, Post, Ratekeeper, Recall,
    },
    seats::Seat,
};
use crate::{
    controller::{
        attendance::await_loss,
        court::{Court, attribute, printed},
        enrolment::address,
        scene::Picture,
    },
    suitability::ControllerTrial,
    voice::Voice,
};

const UNENCRYPTED: EncryptionMode = EncryptionMode {
    kind: EncryptionKind::Disabled,
};

struct Bureau<P: Post> {
    court: Rc<Court>,
    voice: Voice,
    nominee: RefCell<Option<WorkerDetails>>,
    appointee: Rc<RefCell<Option<P::Interface>>>,
    epoch: Rc<Cell<Option<i64>>>,
}

impl<P: Post> Bureau<P> {
    fn stewardship(court: &Rc<Court>) -> Stewardship<Self> {
        let knobs = &court.household.knobs;
        Stewardship {
            office: Self {
                court: court.clone(),
                voice: court.voice(),
                nominee: RefCell::default(),
                appointee: Rc::default(),
                epoch: Rc::default(),
            },
            patterns: Patterns {
                required: P::CONDUCT.required,
                settling: knobs.get(&table::WAIT_FOR_GOOD_RECRUITMENT_DELAY),
                interlude: court.interlude(),
            },
            rhythm: match P::CONDUCT.pace {
                Pace::Throttled => {
                    Rhythm::throttled(knobs.get(&table::CC_THROTTLE_SINGLETON_RERECRUIT_INTERVAL))
                }
                Pace::Immediate => Rhythm::Immediate,
            },
        }
    }

    fn seat(&self) -> &Seat {
        self.court.seats.at(P::OFFICE)
    }

    fn place(&self) -> String {
        let nominee = self.nominee.borrow();
        nominee.as_ref().map(address).unwrap_or_default()
    }

    fn appointee(&self) -> Result<P::Interface, Fault> {
        let appointee = self.appointee.borrow().clone();
        appointee.ok_or_else(|| Fault::violated("an accepted office has an appointee"))
    }

    fn chosen(&self) -> Result<WorkerDetails, Fault> {
        let court = &self.court;
        let picture = Picture::of(court, court.plan.borrow().clone());
        let scene = picture.scene();
        let news = court.news.get().0;
        let staff = match P::OFFICE {
            singletons::Office::EncryptKeyProxy => Vec::new(),
            _ => staff(&news),
        };
        let used = staff.iter().map(|process| process.as_deref());
        let mut usage = used.fold(scene.known_usage(), |mut usage: Usage, process| {
            usage.add(process, 1);
            usage
        });
        let vacancy = Vacancy {
            role: P::CONDUCT.role,
            data_center: scene.cluster.controller.data_center,
            demand: Reach::Restarting,
        };
        let recruiter = scene.roles();
        let sharing = Sharing::default();
        let lead = recruiter.recruit_lead(vacancy, Fitness::Never, &mut usage, &sharing)?;
        Ok(picture.details(lead.worker.index).clone())
    }

    fn prefer_master(&self) {
        let court = &self.court;
        let nominee = self.nominee.borrow().as_ref().map(|nominee| {
            let locality = &nominee.worker.locality;
            attribute(locality, b"processid")
        });
        let master = court.master.borrow().clone();
        let own = attribute(&court.household.locality, b"processid");
        let busy = nominee.is_some_and(|nominee| {
            let is_staff = staff(&court.news.get().0).contains(&nominee);
            nominee != master && (is_staff || nominee == own)
        });
        let follows = P::OFFICE != singletons::Office::BlobMigrator;
        if busy && follows {
            let roll = court.roll.borrow();
            let details = roll.get(&master).map(|enrolled| enrolled.details.clone());
            details
                .into_iter()
                .for_each(|details| drop(self.nominee.replace(Some(details))));
        }
    }
}

impl<P: Post> Office for Bureau<P> {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn note(&self, milestone: Milestone) {
        let name = (P::JOURNAL.milestone)(milestone).into_iter();
        name.for_each(|name| {
            let noted = Event::info(name);
            self.voice.report(match milestone {
                Milestone::Failed(fault) => noted.because(fault),
                _ => noted,
            });
        });
    }

    fn opening(&self) -> Opening {
        P::charter(&self.court).map_or(Opening::AfterRecovery, Opening::Chartered)
    }

    fn government(&self) -> Government {
        let news = self.court.news.get().0;
        let master = self.court.master.borrow().clone();
        let known = master.is_some() && master == attribute(&news.master.locality, b"processid");
        Government {
            master: match known {
                true => Master::Registered,
                false => Master::Unknown,
            },
            stage: Stage::from(news.recovery_state as i32),
        }
    }

    fn government_change(&self) -> Operation<()> {
        self.court.news.next_change().boxed_local()
    }

    fn holder(&self) -> Holder {
        let news = self.court.news.get().0;
        let id = |interface: &P::Interface| P::dossier(interface).id;
        let appointee = self.appointee.borrow().as_ref().map(id);
        match P::holder(&news).map(id) {
            None => Holder::Nobody,
            holder if holder == appointee => Holder::Appointee,
            Some(_) => Holder::Another,
        }
    }

    fn mandate(&self) -> Mandate {
        self.seat().mandate.get()
    }

    fn mandate_change(&self) -> Operation<()> {
        match P::CONDUCT.recall {
            Recall::Possible => self.seat().mandate.next_change().boxed_local(),
            Recall::Impossible => pending().boxed_local(),
        }
    }

    fn license(&self) -> License {
        P::license(&self.court)
    }

    fn license_change(&self) -> Operation<()> {
        P::license_change(&self.court)
    }

    fn revocation(&self) -> Operation<()> {
        P::revocation(&self.court)
    }

    fn nominate(&self) -> Result<(), Fault> {
        self.nominee.replace(Some(self.chosen()?));
        Ok(())
    }

    fn groundwork(&self) -> Option<Operation<()>> {
        let epoch = self.epoch.clone();
        P::epoch(&self.court).map(|claimed| {
            async move {
                epoch.set(Some(claimed.await?));
                Ok(())
            }
            .boxed_local()
        })
    }

    fn appoint(&self) -> Operation<Reply> {
        self.prefer_master();
        let id = P::fresh_id();
        self.seat().recruit.set(Some(id));
        let recruiting = Event::info(P::JOURNAL.recruit)
            .detail(c"Addr", self.place())
            .detail(P::JOURNAL.recruit_label, id.abbreviated());
        self.voice.report(match self.epoch.get() {
            Some(epoch) => recruiting.detail(c"Epoch", epoch),
            None => recruiting,
        });
        let mode = self.court.encryption.promised().outcome();
        let knobs = &self.court.household.knobs;
        let order = Order {
            joining: Endurance {
                seconds: knobs.get(P::CONDUCT.joining),
                slope: 0.0,
            },
            id,
            epoch: self.epoch.get().unwrap_or_default(),
            encryption: mode.and_then(Result::ok).unwrap_or(UNENCRYPTED),
        };
        let network = self.court.household.network.clone();
        let nominee = self.nominee.borrow();
        let recruited = nominee
            .as_ref()
            .map(|nominee| P::recruit(network, &nominee.worker, order));
        let kept = self.appointee.clone();
        async move {
            let recruited = match recruited {
                Some(recruited) => recruited.await.ok(),
                None => None,
            };
            let reply = recruited
                .as_ref()
                .map_or(Reply::Declined, |_| Reply::Accepted);
            recruited
                .into_iter()
                .for_each(|recruited| drop(kept.replace(Some(recruited))));
            Ok(reply)
        }
        .boxed_local()
    }

    fn accept(&self) -> Result<(), Fault> {
        let dossier = P::dossier(&self.appointee()?);
        self.seat().mandate.set(Mandate::Keep);
        self.seat().recruit.set(Some(dossier.id));
        let recruited = Event::info(P::JOURNAL.recruited)
            .detail(c"Addr", self.place())
            .detail(P::JOURNAL.label, dossier.id.abbreviated());
        self.voice.report(recruited);
        Ok(())
    }

    fn dismiss(&self) -> Result<(), Fault> {
        let holder = chair(P::OFFICE).holder(&self.court.news.get().0);
        let holder = holder.filter(|holder| self.court.knows(&holder.locality));
        holder.into_iter().for_each(|holder| {
            let home = attribute(&self.court.household.locality, b"dcid");
            let relieved = Event::info(P::JOURNAL.relieved)
                .detail(P::JOURNAL.label, holder.id.abbreviated())
                .detail(P::JOURNAL.datacenter_label, printed(home));
            self.voice.report(relieved);
            chair(P::OFFICE).halt(&self.court, holder);
        });
        Ok(())
    }

    fn proclaim(&self) -> Result<(), Fault> {
        P::publish(&self.court, Some(self.appointee()?));
        Ok(())
    }

    fn reconsider(&self) {
        self.court.review();
    }

    fn adjourn(&self) {
        self.nominee.replace(None);
        self.appointee.replace(None);
        self.epoch.set(None);
    }

    fn failure(&self) -> Operation<()> {
        let news = self.court.news.get().0;
        let reaction = Endurance {
            seconds: self.court.household.knobs.get(P::CONDUCT.reaction),
            slope: 0.0,
        };
        let holder = P::holder(&news).map(P::dossier);
        let failure = holder.map(|holder| await_loss(&self.court, &holder.wait_failure, reaction));
        failure.unwrap_or(pending().boxed_local())
    }

    fn bury(&self) -> Result<(), Fault> {
        let holder = chair(P::OFFICE).holder(&self.court.news.get().0);
        holder.into_iter().for_each(|holder| {
            let lost = Event::info(P::JOURNAL.lost);
            self.voice
                .report(lost.detail(P::JOURNAL.label, holder.id.abbreviated()));
            match P::CONDUCT.farewell {
                Farewell::Halted => chair(P::OFFICE).halt(&self.court, holder),
                Farewell::Silent => {}
            }
        });
        P::publish(&self.court, None);
        Ok(())
    }

    fn disband(&self) -> Result<(), Fault> {
        P::disband(&self.court);
        Ok(())
    }
}

pub fn staff_offices(court: &Rc<Court>) {
    let crew = &court.crew;
    crew.add(Bureau::<DataDistributor>::stewardship(court).keep());
    crew.add(Bureau::<Ratekeeper>::stewardship(court).keep());
    crew.add(Bureau::<ConsistencyScan>::stewardship(court).keep());
    match court.household.company.controller {
        ControllerTrial::Refused | ControllerTrial::Elections => {}
        ControllerTrial::Everything => {
            crew.add(Bureau::<BlobManager>::stewardship(court).keep());
            crew.add(Bureau::<BlobMigrator>::stewardship(court).keep());
            crew.add(Bureau::<EncryptKeyProxy>::stewardship(court).keep());
        }
    }
}
