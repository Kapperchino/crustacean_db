use std::{cell::RefCell, rc::Rc};

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_log::{
    commit::Commit,
    generation::Generation,
    peek::Peek,
    pop::{Admission, Gatekeeper, Pop, Replay},
    reception::{Answer, Call, Reception},
    recruit::Commission,
    rejoining::{Listing, Primacy},
};
use crustacean_native_network::service::{Asked, Inbox, Vacancy};
use crustacean_native_vitals::drive::Space;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::Promised,
};
use crustacean_wire::{
    interface::{
        common::Void,
        database_info::RecoveryState,
        log::{
            SetClusterRecoveryVersionRequest, StorageBytes, TLogCommitRequest,
            TLogConfirmRunningRequest, TLogDisablePopRequest, TLogEnablePopRequest, TLogInterface,
            TLogLockResult, TLogPeekRequest, TLogPeekStreamRequest, TLogPopRequest,
            TLogQueuingMetricsReply, TLogQueuingMetricsRequest, TLogRecoveryFinishedRequest,
            TLogSnapshotRequest, TrackTLogRecoveryRequest,
        },
    },
    reply::{ReplyPromise, Request},
    uid::Uid,
};
use futures::FutureExt;

use crate::{doors::Doors, voice::Voice};

use super::{
    era::{Era, House},
    letters::{CommitLetter, PeekLetter, STOPPED, asked, submitted},
    lineage::{is_current, news_of},
    realm::{Realm, Scope},
};

pub struct Slot<Q: Request> {
    inbox: Rc<Inbox<Q>>,
    taken: Rc<RefCell<Option<Asked<Q>>>>,
}

impl<Q: Request + 'static> Slot<Q> {
    pub fn new(inbox: Inbox<Q>) -> Self {
        Self {
            inbox: Rc::new(inbox),
            taken: Rc::default(),
        }
    }

    pub fn listen(&self) -> Operation<()> {
        let (inbox, taken) = (self.inbox.clone(), self.taken.clone());
        async move {
            let asked = inbox.next().await?;
            taken.replace(Some(asked));
            Ok(())
        }
        .boxed_local()
    }

    pub fn look<T>(&self, look: impl FnOnce(&Q) -> T) -> T {
        let taken = self.taken.borrow();
        look(&taken.as_ref().expect("a request was heard").request)
    }

    pub fn take(&self) -> Asked<Q> {
        self.taken.take().expect("a request was heard")
    }
}

pub struct Desks {
    pub peeks: Slot<TLogPeekRequest>,
    pub pops: Slot<TLogPopRequest>,
    commits: Slot<TLogCommitRequest>,
    locks: Slot<ReplyPromise<TLogLockResult>>,
    measures: Slot<TLogQueuingMetricsRequest>,
    confirmations: Slot<TLogConfirmRunningRequest>,
    pub failures: RefCell<Option<Inbox<ReplyPromise<Void>>>>,
    pub completions: Slot<TLogRecoveryFinishedRequest>,
    disablings: Slot<TLogDisablePopRequest>,
    enablings: Slot<TLogEnablePopRequest>,
    pub streams: Slot<TLogPeekStreamRequest>,
    pub trackers: Slot<TrackTLogRecoveryRequest>,
    recovery_versions: Slot<SetClusterRecoveryVersionRequest>,
    _snapshots: Inbox<TLogSnapshotRequest>,
}

pub struct Opened {
    pub interface: TLogInterface,
    pub desks: Rc<Desks>,
}

impl Desks {
    pub fn open(doors: &Doors, id: Uid, shared_log: Uid) -> Opened {
        let network = &doors.0.network;
        let usual = Priority::DEFAULT_ENDPOINT;
        let peeks = Vacancy::new(network, Priority::TLOG_PEEK);
        let pops = Vacancy::new(network, Priority::TLOG_POP);
        let commits = Vacancy::new(network, Priority::TLOG_COMMIT);
        let locks = Vacancy::new(network, usual);
        let measures = Vacancy::new(network, Priority::TLOG_QUEUING_METRICS);
        let confirmations = Vacancy::new(network, Priority::TLOG_CONFIRM_RUNNING);
        let failures = Vacancy::new(network, usual);
        let completions = Vacancy::new(network, usual);
        let disablings = Vacancy::new(network, usual);
        let enablings = Vacancy::new(network, usual);
        let snapshots = Vacancy::new(network, usual);
        let streams = Vacancy::new(network, Priority::TLOG_PEEK);
        let trackers = Vacancy::new(network, usual);
        let recovery_versions = Vacancy::new(network, usual);
        let first = network.insert_adjacent(&[
            peeks.stream,
            pops.stream,
            commits.stream,
            locks.stream,
            measures.stream,
            confirmations.stream,
            failures.stream,
            completions.stream,
            disablings.stream,
            enablings.stream,
            snapshots.stream,
            streams.stream,
            trackers.stream,
            recovery_versions.stream,
        ])[0];
        let interface = TLogInterface {
            id,
            shared_log,
            locality: doors.0.locality.clone(),
            peek: doors.at(first),
        };
        let at = |place: u32| first.adjusted(place);
        let desks = Self {
            peeks: Slot::new(peeks.at(first)),
            pops: Slot::new(pops.at(at(1))),
            commits: Slot::new(commits.at(at(2))),
            locks: Slot::new(locks.at(at(3))),
            measures: Slot::new(measures.at(at(4))),
            confirmations: Slot::new(confirmations.at(at(5))),
            failures: RefCell::new(Some(failures.at(at(6)))),
            completions: Slot::new(completions.at(at(7))),
            disablings: Slot::new(disablings.at(at(8))),
            enablings: Slot::new(enablings.at(at(9))),
            _snapshots: snapshots.at(at(10)),
            streams: Slot::new(streams.at(at(11))),
            trackers: Slot::new(trackers.at(at(12))),
            recovery_versions: Slot::new(recovery_versions.at(at(13))),
        };
        Opened {
            interface,
            desks: Rc::new(desks),
        }
    }
}

pub struct FrontDesk {
    pub house: Rc<House>,
    pub era: Rc<Era>,
    pub desks: Rc<Desks>,
    pub news: RefCell<Promised<()>>,
}

impl FrontDesk {
    fn generation(&self) -> &Rc<Generation<Voice>> {
        &self.era.generation
    }

    fn employ(&self, work: impl Future<Output = Result<(), Fault>> + 'static) {
        self.era.berth.crew.add(work);
    }

    fn storage(&self) -> StorageBytes {
        let folder = self.house.household.folder.path();
        let space = Space::around(folder.as_ref()).unwrap_or(Space { total: 0, free: 0 });
        let free = space.free as i64;
        StorageBytes {
            free,
            total: space.total as i64,
            used: self.house.engine.bytes(),
            available: free,
        }
    }
}

impl Reception for FrontDesk {
    fn listen(&self, call: Call) -> Operation<()> {
        let desks = &self.desks;
        match call {
            Call::News => self.news.borrow().clone().boxed_local(),
            Call::PeekStream => desks.streams.listen(),
            Call::Peek => desks.peeks.listen(),
            Call::Pop => desks.pops.listen(),
            Call::Commit => desks.commits.listen(),
            Call::Lock => desks.locks.listen(),
            Call::QueuingMetrics => desks.measures.listen(),
            Call::Confirmation => desks.confirmations.listen(),
            Call::PopsDisabled => desks.disablings.listen(),
            Call::PopsEnabled => desks.enablings.listen(),
            Call::RecoveryVersion => desks.recovery_versions.listen(),
        }
    }

    fn primacy(&self) -> Primacy {
        self.era.berth.terms.primacy
    }

    fn commission(&self) -> Commission {
        match self.generation().stopped.is_settled() {
            true => Commission::Stopped,
            false => Commission::Open,
        }
    }

    fn follow_news(&self) {
        self.news.replace(self.house.household.news.next_change());
    }

    fn enrolment(&self) -> Listing {
        let berth = &self.era.berth;
        let is_enrolled = news_of(&self.house).is_some_and(|news| {
            news.recovery_state as i32 >= RecoveryState::AcceptingCommits as i32
                && is_current(&news.log_system, berth.id)
                && news.log_system.recruitment == berth.terms.recruitment
        });
        match is_enrolled {
            true => Listing::Listed,
            false => Listing::Missing,
        }
    }

    fn join_log_system(&self) -> Result<(), Fault> {
        let berth = &self.era.berth;
        let news = news_of(&self.house);
        let realm =
            news.map(|news| Realm::current(berth.rails(), &news.log_system, Scope::Current));
        berth.outlook.set(realm.transpose()?);
        Ok(())
    }

    fn leave_log_system(&self) {
        self.era.berth.outlook.set(None);
    }

    fn pop_routers(&self) {
        let berth = &self.era.berth;
        let known = self.generation().marks.durable_known_committed.get();
        berth.pop_routers_now(berth.routers_popped.get(), known);
    }

    fn end_epoch(&self) {
        let berth = &self.era.berth;
        let stopped = Event::info(c"TLogAlreadyStopped");
        let id = self.generation().settings.id;
        self.house.voice().report(stopped.detail(c"LogId", id));
        if let Some(realm) = berth.outlook.get() {
            berth.remove_after(realm.lock_every_log());
        }
    }

    fn stream(&self) {
        let asked = self.desks.streams.take();
        asked.caller.answer(Err(ErrorCode::OPERATION_FAILED));
    }

    fn peek(&self) {
        let Asked { request, caller } = self.desks.peeks.take();
        let peek = Peek {
            generation: self.generation().clone(),
            request: asked(&request),
            caller: Box::new(PeekLetter(caller)),
        };
        self.employ(peek.run());
    }

    fn pop(&self) {
        let Asked { request, caller } = self.desks.pops.take();
        let pop = Pop {
            generation: self.generation().clone(),
            tag: request.tag,
            to: request.to,
        };
        self.employ(async move {
            pop.request().await?;
            caller.answer(Ok(Void {}));
            Ok(())
        });
    }

    fn commit(&self) {
        let Asked { request, caller } = self.desks.commits.take();
        let commit = Commit {
            generation: self.generation().clone(),
            submission: submitted(&request),
            committer: Box::new(CommitLetter {
                voice: self.house.voice(),
                messages: request.messages,
                caller,
            }),
        };
        self.employ(commit.run());
    }

    fn refuse_commit(&self) {
        self.desks.commits.take().caller.answer(Err(STOPPED));
    }

    fn lock(&self) {
        let caller = self.desks.locks.take().caller;
        let (generation, house) = (self.generation().clone(), self.house.id);
        let log = self.era.berth.id;
        self.employ(async move {
            let end = generation.clone().lock().await?;
            caller.answer(Ok(TLogLockResult {
                end,
                known_committed: generation.marks.known_committed.get(),
                retired_unknown_versions: Vec::new(),
                id: house,
                unknown_committed: Vec::new(),
                log,
            }));
            Ok(())
        });
    }

    fn measure_queue(&self) {
        let caller = self.desks.measures.take().caller;
        let shared = &self.house.shared;
        caller.answer(Ok(TLogQueuingMetricsReply {
            local_time: shared.host.now(),
            instance: self.house.instance,
            bytes_durable: shared.bytes.durable.get(),
            bytes_input: shared.bytes.input.get(),
            storage: self.storage(),
            version: self.generation().marks.durable_known_committed.get(),
        }));
    }

    fn confirm(&self, answer: Answer) {
        let caller = self.desks.confirmations.take().caller;
        caller.answer(match answer {
            Answer::Granted => Ok(Void {}),
            Answer::Stopped => Err(STOPPED),
        });
    }

    fn disable_pops(&self) {
        let Asked { request, caller } = self.desks.disablings.take();
        let owner = request.snapshot.to_string();
        caller.answer(match Gatekeeper(self.generation()).close(owner) {
            Admission::Granted => Ok(Void {}),
            Admission::Refused => Err(ErrorCode::OPERATION_FAILED),
        });
    }

    fn enable_pops(&self) {
        let Asked { request, caller } = self.desks.enablings.take();
        let owner = request.snapshot.to_string();
        match Gatekeeper(self.generation()).open(owner) {
            Admission::Refused => caller.answer(Err(ErrorCode::OPERATION_FAILED)),
            Admission::Granted => {
                let replay = Replay(self.generation().clone());
                self.employ(async move {
                    replay.run().await?;
                    caller.answer(Ok(Void {}));
                    Ok(())
                });
            }
        }
    }

    fn set_recovery_version(&self) {
        let Asked { request, caller } = self.desks.recovery_versions.take();
        let version: Version = request.recovery_version;
        self.house.shared.recovery_version.set(Some(version));
        caller.answer(Ok(Void {}));
    }
}
