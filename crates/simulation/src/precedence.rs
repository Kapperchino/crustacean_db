use std::ffi::c_void;

use crustacean_cluster_controller::{
    class::Fitness,
    precedence::{
        Announcement, Calendar, Candidate, DataCenter, Elector, Precinct, Preference, Proposal,
        Proximity, Sequence, Succession,
    },
    worker::Candidacy,
};
use crustacean_exported::exported;
use crustacean_runtime::host::Operation;

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Items, flagged},
};

#[repr(C)]
pub struct RawPreference {
    present: i32,
    data_centers: Items<Items<u8>>,
}

#[repr(C)]
pub struct RawProposal {
    controller_first: i32,
    preference: RawPreference,
}

#[repr(C)]
pub struct RawCandidate {
    data_center: Items<u8>,
    proximity: u8,
    fitness: u8,
    withdrawn: u8,
    index: usize,
}

type Receive<T> = extern "C-unwind" fn(*mut c_void, T);
type ReceiveElectors = extern "C-unwind" fn(*mut c_void, Items<RawCandidate>);

#[repr(C)]
pub struct RawPrecinct {
    context: *mut c_void,
    id: [u64; 2],
    desired: extern "C-unwind" fn(*mut c_void, *mut c_void, Receive<&RawPreference>),
    desired_change: extern "C-unwind" fn(*mut c_void) -> *mut RawOperation,
    proposal: extern "C-unwind" fn(*mut c_void, *mut c_void, Receive<&RawProposal>),
    proposal_change: extern "C-unwind" fn(*mut c_void) -> *mut RawOperation,
    propose: extern "C-unwind" fn(*mut c_void, &RawProposal),
    adopt: extern "C-unwind" fn(*mut c_void, &RawProposal),
    controller: extern "C-unwind" fn(*mut c_void, *mut c_void, ReceiveElectors),
    inform_controller: extern "C-unwind" fn(*mut c_void, u8),
    others: extern "C-unwind" fn(*mut c_void, *mut c_void, ReceiveElectors),
    inform: extern "C-unwind" fn(*mut c_void, usize, u8),
    registration: f64,
    quiet: f64,
    rank: f64,
}

pub unsafe fn data_center(raw: &Items<u8>) -> DataCenter {
    unsafe { raw.as_label() }.map(<[u8]>::to_vec)
}

impl RawPreference {
    unsafe fn preference(&self) -> Option<Preference> {
        let data_centers = unsafe { self.data_centers.as_slice() };
        let known = data_centers.iter().map(|raw| unsafe { data_center(raw) });
        flagged(self.present, Some(Preference(known.collect())), None)
    }
}

impl RawProposal {
    pub unsafe fn proposal(&self) -> Proposal {
        Proposal {
            sequence: flagged(
                self.controller_first,
                Sequence::ControllerFirst,
                Sequence::OthersFirst,
            ),
            preference: unsafe { self.preference.preference() },
        }
    }
}

impl RawCandidate {
    unsafe fn elector(&self) -> Elector {
        Elector {
            index: self.index,
            candidate: Candidate {
                data_center: unsafe { data_center(&self.data_center) },
                proximity: Proximity::from(self.proximity),
            },
            fitness: Fitness::from(i32::from(self.fitness)),
            candidacy: flagged(
                i32::from(self.withdrawn),
                Candidacy::Withdrawn,
                Candidacy::Eligible,
            ),
        }
    }
}

extern "C-unwind" fn take_preference(receiver: *mut c_void, raw: &RawPreference) {
    let receiver = unsafe { &mut *receiver.cast::<Option<Preference>>() };
    *receiver = unsafe { raw.preference() };
}

extern "C-unwind" fn take_proposal(receiver: *mut c_void, raw: &RawProposal) {
    let receiver = unsafe { &mut *receiver.cast::<Option<Proposal>>() };
    *receiver = Some(unsafe { raw.proposal() });
}

extern "C-unwind" fn take_electors(receiver: *mut c_void, raw: Items<RawCandidate>) {
    let receiver = unsafe { &mut *receiver.cast::<Vec<Elector>>() };
    let electors = unsafe { raw.as_slice() }.iter();
    receiver.extend(electors.map(|raw| unsafe { raw.elector() }));
}

fn publish(
    context: *mut c_void,
    proposal: &Proposal,
    publish: extern "C-unwind" fn(*mut c_void, &RawProposal),
) {
    let data_centers: Vec<Items<u8>> = proposal
        .preference
        .iter()
        .flat_map(|preference| preference.0.iter())
        .map(|data_center| Items::from(data_center.as_deref()))
        .collect();
    let raw = RawProposal {
        controller_first: match proposal.sequence {
            Sequence::ControllerFirst => 1,
            Sequence::OthersFirst => 0,
        },
        preference: RawPreference {
            present: i32::from(proposal.preference.is_some()),
            data_centers: Items::from(data_centers.as_slice()),
        },
    };
    publish(context, &raw);
}

struct FlowPrecinct {
    host: FlowHost,
    raw: RawPrecinct,
}

impl Precinct for FlowPrecinct {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn desired(&self) -> Option<Preference> {
        let mut desired: Option<Preference> = None;
        let receiver = (&raw mut desired).cast();
        (self.raw.desired)(self.raw.context, receiver, take_preference);
        desired
    }

    fn desired_change(&self) -> Operation<()> {
        finished((self.raw.desired_change)(self.raw.context))
    }

    fn proposal(&self) -> Proposal {
        let mut proposal: Option<Proposal> = None;
        let receiver = (&raw mut proposal).cast();
        (self.raw.proposal)(self.raw.context, receiver, take_proposal);
        proposal.expect("the controller always knows its proposal")
    }

    fn proposal_change(&self) -> Operation<()> {
        finished((self.raw.proposal_change)(self.raw.context))
    }

    fn propose(&self, proposal: &Proposal) {
        publish(self.raw.context, proposal, self.raw.propose);
    }

    fn adopt(&self, proposal: &Proposal) {
        publish(self.raw.context, proposal, self.raw.adopt);
    }

    fn controller(&self) -> Candidate {
        let mut electors: Vec<Elector> = Vec::new();
        let receiver = (&raw mut electors).cast();
        (self.raw.controller)(self.raw.context, receiver, take_electors);
        let controller = electors.pop().expect("the controller is a worker");
        controller.candidate
    }

    fn inform_controller(&self, proximity: Proximity) {
        (self.raw.inform_controller)(self.raw.context, proximity as u8);
    }

    fn others(&self) -> Vec<Elector> {
        let mut electors: Vec<Elector> = Vec::new();
        let receiver = (&raw mut electors).cast();
        (self.raw.others)(self.raw.context, receiver, take_electors);
        electors
    }

    fn inform(&self, announcement: Announcement) {
        let Announcement { index, proximity } = announcement;
        (self.raw.inform)(self.raw.context, index, proximity as u8);
    }
}

impl RawPrecinct {
    fn succession(self) -> Succession<FlowPrecinct> {
        Succession {
            calendar: Calendar {
                registration: self.registration,
                quiet: self.quiet,
                rank: self.rank,
            },
            precinct: FlowPrecinct {
                host: FlowHost { id: self.id },
                raw: self,
            },
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_follow_desired(
    raw: RawPrecinct,
    completion: RawCompletion,
) -> u64 {
    completion.run(raw.succession().follow_desired())
}

#[exported]
pub extern "C-unwind" fn crustacean_follow_proposals(
    raw: RawPrecinct,
    completion: RawCompletion,
) -> u64 {
    completion.run(raw.succession().follow_proposals())
}
