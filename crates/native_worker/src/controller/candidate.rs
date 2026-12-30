use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_cluster_controller::candidacy::{
    Candidate, Connection, Elections, Letterbox, Mail, Persistence, ReplacementPace, Throne,
    await_replacement, keep_seeking, seek_office,
};
use crustacean_coordination::{
    campaign::{Acquaintance, Campaign, CampaignSettings},
    state::{Lag, Slowness},
};
use crustacean_core::error::ErrorCode;
use crustacean_native_network::station::Native;
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_transport::station::Station;
use crustacean_wire::{
    greeting::ProtocolVersion, interface::worker::ControllerInterface, packet::encode, uid::Uid,
};
use crustacean_worker::role::{Beginning, Departure, Ending, Role};
use futures::{FutureExt, future::pending};

use super::{
    ambition::Aspirant,
    electors::Electors,
    reign::Reign,
    switchboard::{Inboxes, Switchboard},
};
use crate::{household::Household, whereabouts::Whereabouts};

const SETTINGS: CampaignSettings = CampaignSettings {
    lag: Lag {
        slowness: Slowness::Occasional,
        longest: 1.0,
    },
    remote_wait: 5.0,
    unfit_wait: 1.0,
    polling: 2.0,
    heartbeat: 0.5,
};
const PACE: ReplacementPace = ReplacementPace {
    check: 5.0,
    grace: 60.0,
};

struct NativeLetterbox {
    host: Native,
    inboxes: Rc<Inboxes>,
}

impl Letterbox for NativeLetterbox {
    type Host = Native;

    fn host(&self) -> &Native {
        &self.host
    }

    fn mail(&self) -> Mail {
        match self.inboxes.have_mail() {
            true => Mail::Waiting,
            false => Mail::Empty,
        }
    }

    fn pace(&self) -> ReplacementPace {
        PACE
    }
}

#[derive(Clone)]
struct Bid {
    interface: ControllerInterface,
    inboxes: Rc<Inboxes>,
    defeat: Eventual<()>,
    replacement: Option<Eventual<()>>,
}

impl Bid {
    fn id(&self) -> Uid {
        self.interface.client.open_database.endpoint.token
    }
}

struct Hopeful {
    household: Rc<Household>,
    whereabouts: Whereabouts,
    bid: RefCell<Option<Bid>>,
}

fn introduction(interface: &ControllerInterface) -> Bytes {
    let version = ProtocolVersion::PLAIN.for_objects().0.to_le_bytes();
    [&version[..], &encode(interface).finish()].concat().into()
}

fn awaited(eventual: Option<Eventual<()>>) -> Operation<()> {
    eventual.map_or(pending().boxed_local(), |eventual| {
        eventual.into_future().boxed_local()
    })
}

impl Hopeful {
    fn host(&self) -> &Native {
        self.household.host()
    }

    fn bid(&self) -> Option<Bid> {
        self.bid.borrow().clone()
    }

    fn id(&self) -> Uid {
        self.bid().map(|bid| bid.id()).unwrap_or_default()
    }
}

impl Candidate for Hopeful {
    fn stand(&self, connection: Connection) {
        let network = &self.household.network;
        let Switchboard { interface, inboxes } = Switchboard::open(network, self.host().contact());
        let inboxes = Rc::new(inboxes);
        let campaign = Campaign::new(
            Electors::of(network, &self.whereabouts.current()),
            Aspirant {
                household: self.household.clone(),
                whereabouts: self.whereabouts.clone(),
            },
            SETTINGS,
            match connection {
                Connection::Untried => Acquaintance::Never,
                Connection::Proven => Acquaintance::Connected,
            },
        );
        let letterbox = NativeLetterbox {
            host: self.host().clone(),
            inboxes: inboxes.clone(),
        };
        let bid = Bid {
            defeat: Eventual::launch(campaign.run(introduction(&interface))),
            replacement: Some(Eventual::launch(await_replacement(letterbox))),
            interface,
            inboxes,
        };
        self.bid.replace(Some(bid));
    }

    fn throne(&self) -> Throne {
        match self.household.controller_id() == self.bid().map(|bid| bid.id()) {
            true => Throne::Ours,
            false => Throne::Another,
        }
    }

    fn throne_change(&self) -> Operation<()> {
        self.household.foyer.leader.next_change().boxed_local()
    }

    fn defeat(&self) -> Operation<()> {
        awaited(self.bid().map(|bid| bid.defeat))
    }

    fn replacement(&self) -> Operation<()> {
        awaited(self.bid().and_then(|bid| bid.replacement))
    }

    fn persistence(&self) -> Persistence {
        let replacement = self.bid().and_then(|bid| bid.replacement);
        match replacement.is_some_and(|replacement| replacement.is_settled()) {
            true => Persistence::Replaced,
            false => Persistence::Standing,
        }
    }

    fn take_office(&self) {
        let mut bid = self.bid.borrow_mut();
        bid.iter_mut().for_each(|bid| bid.replacement = None);
        let id = bid.as_ref().map(Bid::id).unwrap_or_default();
        self.household.begin(Beginning {
            role: Role::ClusterController,
            id,
            worker: Uid::default(),
            origination: "Recruited".to_owned(),
            traits: Vec::new(),
        });
    }

    fn rule(&self) -> Operation<()> {
        let reign = self.bid().map(|bid| Reign {
            household: self.household.clone(),
            whereabouts: self.whereabouts.clone(),
            interface: bid.interface,
            inboxes: bid.inboxes,
            defeat: bid.defeat,
        });
        reign.map_or(pending().boxed_local(), |reign| reign.hold().boxed_local())
    }

    fn report_reign_end(&self, fault: &Fault) {
        let departure = match fault.code {
            ErrorCode::OPERATION_CANCELLED | ErrorCode::COORDINATORS_CHANGED => Departure::Expected,
            _ => Departure::Unexpected,
        };
        self.household.end(Ending {
            role: Role::ClusterController,
            id: self.id(),
            reason: "Error".to_owned(),
            departure,
            fault: Some(*fault),
        });
    }

    fn report_candidacy_end(&self, fault: &Fault) {
        let severity = match fault.code {
            ErrorCode::COORDINATORS_CHANGED => Severity::Info,
            _ => Severity::Error,
        };
        let id = self.id();
        let ended = Event::new(severity, c"ClusterControllerCandidateError")
            .about([id.first, id.second])
            .because(*fault);
        self.host().report(ended);
    }
}

struct Ballots {
    household: Rc<Household>,
    whereabouts: Whereabouts,
}

impl Elections for Ballots {
    fn hold(&self) -> Result<Operation<()>, Fault> {
        let hopeful = Hopeful {
            household: self.household.clone(),
            whereabouts: self.whereabouts.clone(),
            bid: RefCell::default(),
        };
        Ok(seek_office(hopeful).boxed_local())
    }
}

pub async fn stand(household: Rc<Household>, whereabouts: Whereabouts) -> Result<(), Fault> {
    keep_seeking(Ballots {
        household,
        whereabouts,
    })
    .await
}
