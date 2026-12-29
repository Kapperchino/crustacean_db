use std::rc::Rc;

use crustacean_core::{
    address::{Address, Contact},
    error::ErrorCode,
};
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::Setting,
    priority::Priority,
    promise::{Promise, Promised},
    witness::witnessed,
};
use futures::{FutureExt, TryFutureExt, future::select_all};

use crate::{
    journal::{Encounter, Outcome},
    keeper::{Arrival, Keeper},
    network::{Network, Peer},
    reader::Reader,
    station::{Audited, Correspondent, Link, Listener, Station, Trust},
};

const IN_USE: Fault = Fault::genuine(ErrorCode::ADDRESS_IN_USE);
const TIMED_OUT: Fault = Fault::genuine(ErrorCode::TIMED_OUT);
const EARLIEST: f64 = 1.0;

pub struct Entrance<S: Station>(pub Network<S>);

impl<S: Station> Clone for Entrance<S> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

enum Visit<S: Station> {
    Introduced(Rc<Peer<S>>),
    Overdue,
}

impl<S: Station> Entrance<S> {
    fn station(&self) -> &S {
        self.0.station()
    }

    pub async fn listen(self, place: Address) -> Result<(), Fault> {
        let station = self.station();
        let visitors = Crew::default();
        let listener = station.listen(place)?;
        let contact = station.contact();
        if station.setting() == Setting::Real && contact.primary.port == 0 {
            let assigned = listener.address();
            station.report(
                Event::info(c"UpdatingListenAddress")
                    .unnamed()
                    .detail(c"AssignedListenAddress", assigned.to_string()),
            );
            station.set_contact(Contact {
                primary: assigned,
                ..contact
            });
            station.trace_as(assigned);
        }
        let admitted = self.admit(&listener, place, &visitors).await;
        admitted.inspect_err(|fault| {
            if fault.code != ErrorCode::OPERATION_CANCELLED {
                let failed = Event::error(c"ListenError").unnamed();
                station.report(failed.because(*fault));
            }
        })
    }

    async fn admit(
        &self,
        listener: &S::Listener,
        place: Address,
        visitors: &Crew,
    ) -> Result<(), Fault> {
        let (station, batch) = (self.station(), self.0.rules().accept_batch);
        let mut accepted = 0;
        loop {
            if let Some(link) = listener.accept().await? {
                station.report(
                    Event::info(c"ConnectionFrom")
                        .about(link.id())
                        .once_per_second()
                        .detail(c"FromAddress", link.far_end().to_string())
                        .detail(c"ListenAddress", place.to_string()),
                );
                visitors.add(self.clone().welcome(link));
            }
            accepted += 1;
            if accepted % batch == 0 {
                station.pause(0.0, Priority::ACCEPT_SOCKET).await?;
            }
        }
    }

    async fn welcome(self, link: S::Link) -> Result<(), Fault> {
        let encounter = Encounter {
            time: self.station().now(),
            address: link.far_end(),
            outcome: Outcome::Success,
        };
        let turned_away = |fault: Fault| {
            if fault.code != ErrorCode::OPERATION_CANCELLED {
                self.station().report(
                    Event::info(c"IncomingConnectionError")
                        .about(link.id())
                        .because(fault)
                        .once_per_second()
                        .detail(c"FromAddress", link.far_end().to_string()),
                );
                self.0.note_encounter(Encounter {
                    outcome: Outcome::Failure,
                    ..encounter
                });
            }
            link.close();
        };
        let met = witnessed(turned_away, self.meet(&link, encounter)).await;
        met.or(Ok(()))
    }

    async fn meet(&self, link: &S::Link, encounter: Encounter) -> Result<(), Fault> {
        link.accept_handshake().await?;
        let introduced = Promise::default();
        let reader = Reader::incoming(&self.0, link.clone(), introduced.clone());
        let reader = Eventual::launch(reader.read());
        self.0.note_encounter(encounter);
        match self.visit(&reader, introduced.promised()).await? {
            Visit::Introduced(peer) => self.receive(&peer, link, reader),
            Visit::Overdue => Err(TIMED_OUT),
        }
    }

    async fn visit(
        &self,
        reader: &Eventual<()>,
        introduced: Promised<Rc<Peer<S>>>,
    ) -> Result<Visit<S>, Fault> {
        let reading = reader.clone().into_future().map(|read| {
            read.and_then(|()| Err(Fault::violated("a connection is read until it fails")))
        });
        let patience = self.0.rules().monitor_timeout;
        let expiry = async {
            self.station()
                .pause_about(patience, Priority::DEFAULT_DELAY)
                .await
        };
        let visits = [
            reading.boxed_local(),
            introduced.map_ok(Visit::Introduced).boxed_local(),
            expiry.map_ok(|()| Visit::Overdue).boxed_local(),
        ];
        let (visit, _, _) = select_all(visits).await;
        visit
    }

    fn counterpart(&self, address: Address) -> Address {
        let Contact { primary, secondary } = self.station().contact();
        secondary
            .filter(|secondary| secondary.is_encrypted() == address.is_encrypted())
            .unwrap_or(primary)
    }

    fn receive(
        &self,
        peer: &Rc<Peer<S>>,
        link: &S::Link,
        reader: Eventual<()>,
    ) -> Result<(), Fault> {
        let (station, address) = (self.station(), peer.address);
        let standing = peer.raw.standing();
        let incoming = &peer.raw.attempts().incoming;
        incoming.set(incoming.get() + 1);
        (address.is_public() || standing.idle.get())
            .then_some(())
            .ok_or(IN_USE)?;
        let local = self.counterpart(address);
        let connected_at = standing.connected_at.get();
        let is_stale = connected_at > EARLIEST
            && station.now() - connected_at > self.0.rules().always_accept_delay;
        let is_preferred =
            !address.is_public() || standing.idle.get() || address > local || is_stale;
        match is_preferred {
            true => {
                let is_trusted = station.allows(link.far_end()) == Trust::Trusted
                    && link.trust() == Trust::Trusted;
                station.audit(
                    Audited::Admitted,
                    Event::info(c"IncomingConnection")
                        .about(link.id())
                        .once_per_second()
                        .detail(c"FromAddr", link.far_end().to_string())
                        .detail(c"CanonicalAddr", address.to_string())
                        .detail(c"IsPublic", i64::from(address.is_public()))
                        .detail(c"Trusted", i64::from(is_trusted)),
                );
                peer.dismiss();
                self.0.introduce(peer);
                let link = link.clone();
                Keeper::employ(&self.0, peer, Some(Arrival { link, reader }));
            }
            false => {
                station.report(
                    Event::new(Severity::Info, c"RedundantConnection")
                        .about(link.id())
                        .once_per_second()
                        .detail(c"FromAddr", link.far_end().to_string())
                        .detail(c"CanonicalAddr", address.to_string())
                        .detail(c"LocalAddr", local.to_string()),
                );
                reader.cancel();
                link.close();
            }
        }
        Ok(())
    }
}
