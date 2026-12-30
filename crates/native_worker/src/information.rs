use std::rc::Rc;

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_native_network::{
    service::{Asked, Caller, Interface, Place},
    socket::wire::{contact, network_address},
    station::NativeNetwork,
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    tasks::TaskId,
};
use crustacean_transport::station::Station;
use crustacean_wire::{
    address::{AddressList, Endpoint, RequestStream},
    greeting::ProtocolVersion,
    interface::{
        database_info::ServerDbInfo,
        worker::{DatabaseInfoRequest, MissedEndpoints},
    },
    streaming::Streamed,
    uid::Uid,
};
use crustacean_worker::{
    database_info::{Edition, Receipt, Roll},
    identity::keep_cluster_id,
    relay::{Answer, Endpoint as Recipient, Post, Relay},
};
use futures::FutureExt;

use crate::household::{Household, News};

const SEND_AMOUNT: usize = 5;
const NEVER_INFORMED: Edition = Edition {
    generation: 0,
    controller: Uid {
        first: 0,
        second: 0,
    },
};

struct Messenger {
    network: NativeNetwork,
    information: Bytes,
}

fn endpoint(recipient: &Recipient) -> Endpoint {
    Endpoint {
        addresses: AddressList {
            primary: network_address(recipient.contact.primary),
            secondary: recipient.contact.secondary.map(network_address),
        },
        token: recipient.token,
    }
}

fn recipient(endpoint: Endpoint) -> Recipient {
    Recipient {
        contact: contact(endpoint.addresses),
        token: endpoint.token,
    }
}

impl Post for Messenger {
    fn forward(&self, recipient: &Recipient, followers: &[Recipient]) -> Operation<Answer> {
        let place = Place {
            contact: recipient.contact.facing(&self.network.station().contact()),
            token: recipient.token,
        };
        let (network, information) = (self.network.clone(), self.information.clone());
        let recipients = followers.iter().map(endpoint).collect();
        async move {
            let worker = Interface::at(&network, place);
            let request = |reply| DatabaseInfoRequest {
                information,
                recipients,
                reply,
            };
            let missed = worker.attempt(0, request).await;
            Ok(missed.map_or(Answer::Unreachable, |missed| {
                let missed = missed.endpoints.into_iter();
                Answer::Missed(missed.map(self::recipient).collect())
            }))
        }
        .boxed_local()
    }
}

pub async fn broadcast(
    network: NativeNetwork,
    information: Bytes,
    readers: Vec<Endpoint>,
) -> Result<Vec<Endpoint>, Fault> {
    let relay = Relay {
        post: Messenger {
            network,
            information,
        },
        recipients: readers.into_iter().map(recipient).collect(),
        behind: None,
        amount: SEND_AMOUNT,
    };
    let missed = relay.run().await?;
    Ok(missed.iter().map(endpoint).collect())
}

fn roll(information: &ServerDbInfo) -> Roll {
    let id = |id: Option<Uid>| id.unwrap_or_default();
    Roll {
        change: information.id,
        generation: information.generation,
        master: information.master.get_commit_version().endpoint.token,
        ratekeeper: id(information.ratekeeper.as_ref().map(|role| role.id)),
        data_distributor: id(information.distributor.as_ref().map(|role| role.id)),
        blob_manager: id(information.blob_manager.as_ref().map(|role| role.id)),
        blob_migrator: id(information.blob_migrator.as_ref().map(|role| role.id)),
        encrypt_key_proxy: id(information
            .client
            .encrypt_key_proxy
            .as_ref()
            .map(|role| role.id)),
    }
}

pub fn receive(
    household: &Rc<Household>,
    own: Option<&RequestStream>,
    asked: Asked<DatabaseInfoRequest>,
) {
    let Asked { request, caller } = asked;
    match ServerDbInfo::parse(request.information.clone()) {
        Ok(information) => sort(household, own, request, information, caller),
        Err(error) => {
            let unreadable = Event::error(c"ServerDBInfoUnreadable")
                .unnamed()
                .detail(c"Reason", format!("{error:#}"));
            household.host().report(unreadable);
            caller.answer(Err(ErrorCode::SERIALIZATION_FAILED));
        }
    }
}

fn sort(
    household: &Rc<Household>,
    own: Option<&RequestStream>,
    request: DatabaseInfoRequest,
    information: ServerDbInfo,
    caller: Caller<MissedEndpoints>,
) {
    let news = News(Rc::new(information));
    let held = household.news.get();
    let held = held.map_or(NEVER_INFORMED, |news| news.edition());
    let receipt = news.edition().received(held, household.controller_id());
    match receipt {
        Receipt::Outdated => {
            let own = own.map(|own| own.endpoint.clone());
            let missed = request.recipients.into_iter().chain(own);
            caller.answer(Ok(MissedEndpoints {
                endpoints: missed.collect(),
            }));
        }
        Receipt::FromAnotherController => {
            relay(
                household,
                request,
                own.map(|own| own.endpoint.clone()),
                caller,
            );
        }
        Receipt::New => {
            household.host().report(roll(&news.0).announced());
            remember_cluster(household, news.0.client.cluster_id);
            household.news.set(Some(news));
            relay(household, request, None, caller);
        }
        Receipt::Known => relay(household, request, None, caller),
    }
}

fn relay(
    household: &Rc<Household>,
    request: DatabaseInfoRequest,
    behind: Option<Endpoint>,
    caller: Caller<MissedEndpoints>,
) {
    let relay = Relay {
        post: Messenger {
            network: household.network.clone(),
            information: request.information,
        },
        recipients: request.recipients.into_iter().map(recipient).collect(),
        behind: behind.map(recipient),
        amount: SEND_AMOUNT,
    };
    TaskId::spawn(relay.run(), move |missed| {
        caller.answer(match missed {
            Ok(missed) => Ok(MissedEndpoints {
                endpoints: missed.iter().map(endpoint).collect(),
            }),
            Err(_) => Err(ErrorCode::BROKEN_PROMISE),
        });
    });
}

fn remember_cluster(household: &Rc<Household>, cluster: Uid) {
    if household.cluster_id.get().is_none() && cluster != Uid::default() {
        let household = household.clone();
        let remembering = household.clone();
        household.crew.add(async move {
            let (host, folder) = (remembering.host().clone(), remembering.folder.clone());
            keep_cluster_id(host, folder, ProtocolVersion::PLAIN, cluster).await?;
            remembering.cluster_id.set(Some(cluster));
            Ok::<(), Fault>(())
        });
    }
}
