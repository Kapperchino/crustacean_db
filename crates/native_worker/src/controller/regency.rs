use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_cluster_controller::{
    muster::Past,
    regent::{Audience, Petition, Reading, Subject, Throne, Whereabouts},
};
use crustacean_core::version::Version;
use crustacean_native_coordinator::presence::stream;
use crustacean_native_network::service::{Asked, Inbox, Vacancy};
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_transport::station::Station;
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::{VersionVector, Void},
        proxy::{
            CommitProxyInterface, CommitTransactionRequest, GetReadVersionReply,
            GetReadVersionRequest, GlobalConfigRequest, GrvProxyInterface, HealthMetricsRequest,
            MutationRecord,
        },
    },
    reply::{ReplyPromise, Request},
    uid::Uid,
};
use futures::{FutureExt, future::select};

use super::dominion::{Change, Dominion, Frontends};
use crate::{
    employment::await_failure,
    proxy_inboxes::{Inboxes, Switchboard},
    state_world::described,
};

const TENTATIVE: u32 = 1 | 2;
const LOCKED: &[u8] = b"\xff/dbLocked";
const METADATA_VERSION: &[u8] = b"\xff/metadataVersion";
const CONFIGURATION: &[u8] = b"\xff/conf/";
const CONFIGURATION_END: &[u8] = b"\xff/conf0";

type Slot<T> = Rc<RefCell<Option<T>>>;

struct Seat {
    versions: Rc<Inbox<GetReadVersionRequest>>,
    commits: Rc<Inboxes>,
    failure: Eventual<()>,
    _health: Inbox<HealthMetricsRequest>,
    _settings: Inbox<GlobalConfigRequest>,
}

pub struct NativeThrone {
    dominion: Rc<Dominion>,
    activation: Eventual<()>,
    seat: RefCell<Option<Seat>>,
    version: Slot<Asked<GetReadVersionRequest>>,
    commit: Slot<CommitTransactionRequest>,
    declared: Rc<RefCell<Change>>,
    locked: Cell<Flag>,
    metadata_version: RefCell<Option<Bytes>>,
}

fn unseated() -> Fault {
    Fault::violated("a regent serves after ascending")
}

fn waived<Q: Request + 'static>(
    inboxes: Rc<Inboxes>,
    inbox: impl Fn(&Inboxes) -> &Inbox<Q> + 'static,
) -> Operation<()> {
    async move {
        inbox(&inboxes).next().await?.caller.withhold();
        Ok(())
    }
    .boxed_local()
}

fn concerns_configuration(mutation: &MutationRecord) -> bool {
    let (first, second) = (mutation.first.as_ref(), mutation.second.as_ref());
    match mutation.kind {
        MutationRecord::SET => first.starts_with(CONFIGURATION),
        MutationRecord::CLEAR_RANGE => first < CONFIGURATION_END && second > CONFIGURATION,
        _ => false,
    }
}

impl NativeThrone {
    pub fn new(dominion: &Rc<Dominion>, seconds: f64, declared: Rc<RefCell<Change>>) -> Self {
        let rest = dominion.voice.pause(seconds, Priority::DEFAULT_DELAY);
        Self {
            dominion: dominion.clone(),
            activation: Eventual::launch(rest),
            seat: RefCell::default(),
            version: Rc::default(),
            commit: Rc::default(),
            declared,
            locked: Cell::new(Flag::Off),
            metadata_version: RefCell::default(),
        }
    }

    fn seated<T: 'static>(&self, serve: impl FnOnce(&Seat) -> Operation<T>) -> Operation<T> {
        let seat = self.seat.borrow();
        let served = seat.as_ref().map(serve);
        served.unwrap_or_else(|| async { Err(unseated()) }.boxed_local())
    }
}

impl Throne for NativeThrone {
    fn activation(&self) -> Operation<()> {
        self.activation.clone().into_future().boxed_local()
    }

    fn ascend(&self) -> Result<(), Fault> {
        let network = self.dominion.network();
        let own = network.station().contact();
        let Switchboard {
            first,
            failure,
            inboxes,
        } = Switchboard::open(network);
        let versions = Vacancy::new(network, Priority::READ_SOCKET);
        let vigil: Vacancy<ReplyPromise<Void>> = Vacancy::new(network, Priority::DEFAULT_ENDPOINT);
        let health = Vacancy::new(network, Priority::DEFAULT_ENDPOINT);
        let settings = Vacancy::new(network, Priority::DEFAULT_ENDPOINT);
        let start = network.insert_adjacent(&[
            versions.stream,
            vigil.stream,
            health.stream,
            settings.stream,
        ])[0];
        self.dominion.provisional.replace(Frontends {
            commit_proxies: vec![CommitProxyInterface {
                process_id: None,
                provisional: Flag::On,
                commit: stream(own)(first),
            }],
            grv_proxies: vec![GrvProxyInterface {
                process_id: None,
                provisional: Flag::On,
                get_read_version: stream(own)(start),
            }],
            resolvers: Vec::new(),
        });
        let commit = Box::pin(await_failure(failure));
        let grv = Box::pin(await_failure(vigil.at(start.adjusted(1))));
        self.seat.replace(Some(Seat {
            versions: Rc::new(versions.at(start)),
            commits: Rc::new(inboxes),
            failure: Eventual::launch(async move { select(commit, grv).await.factor_first().0 }),
            _health: health.at(start.adjusted(2)),
            _settings: settings.at(start.adjusted(3)),
        }));
        self.dominion.registering.fire();
        let lock = self.dominion.stored(LOCKED);
        self.locked
            .set(match lock.is_some_and(|lock| !lock.is_empty()) {
                true => Flag::On,
                false => Flag::Off,
            });
        self.metadata_version
            .replace(self.dominion.stored(METADATA_VERSION));
        Ok(())
    }

    fn version_request(&self) -> Operation<Reading> {
        let slot = self.version.clone();
        self.seated(|seat| {
            let versions = seat.versions.clone();
            async move {
                let asked = versions.next().await?;
                let reading = match asked.request.flags & TENTATIVE {
                    TENTATIVE => Reading::Tentative,
                    _ => Reading::Strict,
                };
                slot.replace(Some(asked));
                Ok(reading)
            }
            .boxed_local()
        })
    }

    fn epoch_end(&self) -> Version {
        self.dominion.bounds.get().end
    }

    fn answer_version(&self, audience: Audience) {
        let asked = self.version.take().into_iter();
        let provisional = self.dominion.provisional.borrow();
        let proxy = provisional.grv_proxies.first();
        let proxy = proxy.map(|proxy| proxy.get_read_version.endpoint.token);
        asked.for_each(|asked| match audience {
            Audience::Withheld => asked.caller.withhold(),
            Audience::Granted => asked.caller.answer(Ok(GetReadVersionReply {
                version: self.epoch_end(),
                locked: self.locked.get(),
                metadata_version: self.metadata_version.borrow().clone(),
                proxy: proxy.unwrap_or_default(),
                ..unthrottled()
            })),
        });
    }

    fn commit_request(&self) -> Operation<()> {
        let slot = self.commit.clone();
        slot.take();
        self.seated(|seat| {
            let inboxes = seat.commits.clone();
            async move {
                let Asked { request, caller } = inboxes.commits.next().await?;
                caller.withhold();
                slot.replace(Some(request));
                Ok(())
            }
            .boxed_local()
        })
    }

    fn petition(&self) -> Option<Petition> {
        let commit = self.commit.borrow();
        let transaction = &commit.as_ref()?.transaction;
        Petition::new(
            transaction.mutations.len(),
            transaction.read_snapshot,
            self.epoch_end(),
            &transaction.read_conflicts,
        )
    }

    fn subject(&self, mutation: usize) -> Subject {
        let commit = self.commit.borrow();
        let transaction = commit.as_ref().map(|commit| &commit.transaction);
        let mutation = transaction.and_then(|transaction| transaction.mutations.get(mutation));
        let seen = Event::info(c"PM_CTM");
        let seen = seen.detail(c"M", mutation.map(described).unwrap_or_default());
        self.dominion.report(seen);
        match mutation.is_some_and(concerns_configuration) {
            true => Subject::Configuration,
            false => Subject::Other,
        }
    }

    fn declare(&self) {
        let commit = self.commit.borrow();
        let change = commit.as_ref().map(|commit| {
            let mutations = commit.transaction.mutations.iter();
            Change {
                mutations: mutations.map(MutationRecord::expanded).collect(),
                write_conflicts: commit.transaction.write_conflicts.clone(),
            }
        });
        self.declared.replace(change.unwrap_or_default());
    }

    fn location_request(&self, whereabouts: Whereabouts) -> Operation<()> {
        self.seated(|seat| {
            let inboxes = seat.commits.clone();
            match whereabouts {
                Whereabouts::Shards => waived(inboxes, |inboxes| &inboxes.locations),
                Whereabouts::Granules => waived(inboxes, |inboxes| &inboxes.granules),
            }
        })
    }

    fn ignore_location(&self, _whereabouts: Whereabouts) {}

    fn failure(&self) -> Operation<()> {
        self.seated(|seat| seat.failure.clone().into_future().boxed_local())
    }
}

fn unthrottled() -> GetReadVersionReply {
    GetReadVersionReply {
        process_busy_time: 0,
        version: Version(0),
        locked: Flag::Off,
        metadata_version: None,
        tag_throttles: Vec::new(),
        mid_shard_size: 0,
        default_throttled: Flag::Off,
        batch_throttled: Flag::Off,
        version_vector: VersionVector::at(Version(-1)),
        proxy: Uid::default(),
        tag_throttled_duration: 0.0,
    }
}

pub fn past(dominion: &Dominion) -> Past {
    match dominion.ledger.former.borrow().log_sets.is_empty() {
        true => Past::Nothing,
        false => Past::Logs,
    }
}
