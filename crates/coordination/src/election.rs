use bytes::Bytes;
use crustacean_runtime::{event::Detail, fault::Fault};

use crate::{
    ask::{Ask, Reply},
    codec::Coded,
    identity::Identity,
    leader::Leader,
    office::{Audience, Office, Visitor},
};

pub type Visiting<O> = <<O as Office>::Audience as Audience>::Visitor;
pub type Contacting<O> = <<O as Office>::Audience as Audience>::Contacts;

pub struct Lookup {
    pub key: Bytes,
    pub known: Identity,
}

impl Coded for Lookup {
    fn write(&self, output: &mut Vec<u8>) {
        self.key.write(output);
        self.known.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            key: Bytes::read(input)?,
            known: Identity::read(input)?,
        })
    }
}

pub struct Candidacy {
    pub key: Bytes,
    pub candidate: Leader,
    pub known: Identity,
    pub previous: Identity,
}

impl Coded for Candidacy {
    fn write(&self, output: &mut Vec<u8>) {
        self.key.write(output);
        self.candidate.write(output);
        self.known.write(output);
        self.previous.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            key: Bytes::read(input)?,
            candidate: Leader::read(input)?,
            known: Identity::read(input)?,
            previous: Identity::read(input)?,
        })
    }
}

pub struct Pulse {
    pub key: Bytes,
    pub leader: Leader,
    pub previous: Identity,
}

impl Coded for Pulse {
    fn write(&self, output: &mut Vec<u8>) {
        self.key.write(output);
        self.leader.write(output);
        self.previous.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            key: Bytes::read(input)?,
            leader: Leader::read(input)?,
            previous: Identity::read(input)?,
        })
    }
}

pub struct Forward {
    pub key: Bytes,
    pub connection: Bytes,
}

impl Coded for Forward {
    fn write(&self, output: &mut Vec<u8>) {
        self.key.write(output);
        self.connection.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            key: Bytes::read(input)?,
            connection: Bytes::read(input)?,
        })
    }
}

pub struct Visit<O: Office> {
    pub lookup: Lookup,
    pub contacts: Contacting<O>,
    pub visitor: Visiting<O>,
}

pub struct Inquiry<O: Office> {
    pub lookup: Lookup,
    pub contacts: Contacting<O>,
    pub reply: Reply<Option<Leader>>,
}

pub enum ElectionRequest<O: Office> {
    Visit(Visit<O>),
    Inquiry(Inquiry<O>),
    Nominee(Ask<Lookup, Option<Leader>>),
    Candidacy(Ask<Candidacy, Option<Leader>>),
    Pulse(Ask<Pulse, bool>),
    Forward(Ask<Forward, ()>),
}

impl<O: Office> ElectionRequest<O> {
    pub fn key(&self) -> &Bytes {
        match self {
            Self::Visit(visit) => &visit.lookup.key,
            Self::Inquiry(inquiry) => &inquiry.lookup.key,
            Self::Nominee(ask) => &ask.question.key,
            Self::Candidacy(ask) => &ask.question.key,
            Self::Pulse(ask) => &ask.question.key,
            Self::Forward(ask) => &ask.question.key,
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            Self::Visit(_) => "OpenDatabaseCoordRequest",
            Self::Inquiry(_) => "ElectionResultRequest",
            Self::Nominee(_) => "GetLeaderRequest",
            Self::Candidacy(_) => "CandidacyRequest",
            Self::Pulse(_) => "LeaderHeartbeatRequest",
            Self::Forward(_) => "ForwardRequest",
        }
    }

    pub fn credentials(&self, office: &O) -> Vec<Detail> {
        let cluster_key = || Detail {
            name: c"ClusterKey".into(),
            value: (&office.cluster_key()).into(),
        };
        let coordinators = |contacts| Detail {
            name: c"IncomingCoordinators".into(),
            value: (&office.coordinators_in(contacts)).into(),
        };
        match self {
            Self::Visit(visit) => vec![coordinators(&visit.contacts)],
            Self::Inquiry(inquiry) => vec![cluster_key(), coordinators(&inquiry.contacts)],
            Self::Nominee(_) => vec![cluster_key()],
            Self::Candidacy(_) | Self::Pulse(_) | Self::Forward(_) => Vec::new(),
        }
    }

    pub fn redirect(self, office: &O, leader: Leader) {
        match self {
            Self::Visit(visit) => visit
                .visitor
                .redirect(office.fresh_identity(), &leader.information),
            Self::Inquiry(inquiry) => inquiry.reply.answer(Some(leader)),
            Self::Nominee(ask) => ask.reply.answer(Some(leader)),
            Self::Candidacy(ask) => ask.reply.answer(Some(leader)),
            Self::Pulse(ask) => ask.reply.answer(false),
            Self::Forward(ask) => ask.reply.answer(()),
        }
    }

    pub fn refuse(self, fault: Fault) {
        match self {
            Self::Visit(visit) => visit.visitor.refuse(fault),
            Self::Inquiry(inquiry) => inquiry.reply.refuse(fault),
            Self::Nominee(ask) => ask.reply.refuse(fault),
            Self::Candidacy(ask) => ask.reply.refuse(fault),
            Self::Pulse(ask) => ask.reply.refuse(fault),
            Self::Forward(ask) => ask.reply.refuse(fault),
        }
    }
}
