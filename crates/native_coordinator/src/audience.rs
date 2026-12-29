use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_coordination::{
    identity::Identity,
    leader::Leader,
    office::{Audience, Bulletin, Visitor},
};
use crustacean_core::error::ErrorCode;
use crustacean_native_network::{cluster::Cluster, service::Caller, station::NativeNetwork};
use crustacean_runtime::{crew::Crew, fault::Fault, host::Operation, trigger::Watched};
use crustacean_wire::{
    interface::coordination::{ClientDbInfo, TenantMode},
    packet::encode,
    uid::Uid,
};
use futures::FutureExt;

use crate::{
    translation::{code, uid},
    watch::{Follow, Nominees},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notice {
    pub id: Uid,
    pub redirection: Option<Bytes>,
    pub message: Bytes,
}

pub struct Foyer {
    pub notice: Watched<Option<Notice>>,
    pub leader: Watched<Option<Elected>>,
    pub network: NativeNetwork,
}

#[derive(Clone, Debug)]
pub struct Elected(pub Leader);

impl PartialEq for Elected {
    fn eq(&self, Self(other): &Self) -> bool {
        self.0.change == other.change && self.0.information == other.information
    }
}

pub fn redirection(id: Uid, connection: &Bytes) -> ClientDbInfo {
    ClientDbInfo {
        grv_proxies: Vec::new(),
        commit_proxies: Vec::new(),
        id,
        forward: Some(connection.clone()),
        history: Vec::new(),
        tenant_mode: TenantMode { mode: 0 },
        encrypt_key_proxy: None,
        cluster_id: Uid::default(),
        cluster_type: 0,
        metacluster_name: None,
    }
}

pub struct NativeVisitor {
    pub caller: Caller<ClientDbInfo>,
}

impl Visitor for NativeVisitor {
    fn redirect(self, bulletin: Identity, connection: &Bytes) {
        self.caller
            .answer(Ok(redirection(uid(bulletin), connection)));
    }

    fn refuse(self, fault: Fault) {
        self.caller.answer(Err(code(fault)));
    }
}

pub struct NativeAudience {
    foyer: Rc<Foyer>,
    guests: RefCell<usize>,
}

impl NativeAudience {
    pub fn new(network: &NativeNetwork) -> Self {
        Self {
            foyer: Rc::new(Foyer {
                notice: Watched::new(None),
                leader: Watched::new(None),
                network: network.clone(),
            }),
            guests: RefCell::default(),
        }
    }
}

impl Audience for NativeAudience {
    type Visitor = NativeVisitor;
    type Contacts = Cluster;
    type Pursuit = Crew;

    fn pursue(&self, contacts: &Cluster) -> Crew {
        let crew = Crew::default();
        let foyer = &self.foyer;
        crew.add(Nominees::of(contacts, foyer).watch());
        crew.add(Follow::new(foyer).follow());
        crew
    }

    fn admit(&self, _visitor: &NativeVisitor) {
        *self.guests.borrow_mut() += 1;
    }

    fn dismiss(&self, _visitor: &NativeVisitor) {
        *self.guests.borrow_mut() -= 1;
    }

    fn inform(&self, visitor: NativeVisitor) {
        match self.foyer.notice.get() {
            Some(notice) => visitor.caller.relay(&notice.message),
            None => visitor.refuse(Fault::genuine(ErrorCode::BROKEN_PROMISE)),
        }
    }

    fn bulletin(&self) -> Bulletin {
        match self.foyer.notice.get() {
            None => Bulletin::Unwritten,
            Some(Notice {
                redirection: Some(_),
                ..
            }) => Bulletin::Redirection,
            Some(notice) => Bulletin::Current(crate::translation::identity(notice.id)),
        }
    }

    fn next_bulletin(&self) -> Operation<()> {
        self.foyer.notice.next_change().boxed_local()
    }

    fn redirect(&self, bulletin: Identity, connection: &Bytes) {
        self.foyer.redirect(uid(bulletin), connection);
    }

    fn leader(&self) -> Option<Leader> {
        self.foyer.leader.get().map(|Elected(leader)| leader)
    }

    fn next_leader(&self) -> Operation<()> {
        self.foyer.leader.next_change().boxed_local()
    }
}

impl Foyer {
    pub fn redirect(&self, id: Uid, connection: &Bytes) {
        let outcome: Result<ClientDbInfo, ErrorCode> = Ok(redirection(id, connection));
        self.notice.set(Some(Notice {
            id,
            redirection: Some(connection.clone()),
            message: encode(&outcome).finish(),
        }));
    }
}
