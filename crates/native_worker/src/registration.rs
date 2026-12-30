use std::{
    cell::{Cell, RefCell},
    fs,
    rc::Rc,
};

use crustacean_core::version::Version;
use crustacean_native_network::{cluster::Cluster, station::Native};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        configuration::{BroadcastInterface, KnobClassSet},
        worker::{RegisterWorkerReply, RegisterWorkerRequest, WorkerInterface},
    },
    reply::ReplyPromise,
    uid::Uid,
};
use crustacean_worker::registration::{
    ClusterFile, DatabaseInfo, Desk, DiskFiles, Mismatch, Particulars,
};
use futures::{FutureExt, future::select_all};

use crate::{
    class::Class,
    household::{Household, UNRANKED},
    insistence::{insist, unless_gone},
    storage::offering,
    suitability::{PLAYABLE, Suitability},
};

const UNSUITABLE: &str = "unsuitable_process_class";
const WRONG_FILE: &str = "incorrect_cluster_file_contents";

struct Papers {
    household: Rc<Household>,
    worker: WorkerInterface,
    broadcasts: BroadcastInterface,
    connection: Rc<RefCell<Cluster>>,
    generation: Cell<i64>,
    is_file_wrong: Cell<Flag>,
    standing: RefCell<RegisterWorkerReply>,
    reply: RefCell<Option<RegisterWorkerReply>>,
}

#[derive(Clone)]
pub struct Introduction(Rc<Papers>);

impl Introduction {
    pub fn new(
        household: Rc<Household>,
        worker: WorkerInterface,
        broadcasts: BroadcastInterface,
        connection: Rc<RefCell<Cluster>>,
    ) -> Self {
        Self(Rc::new(Papers {
            standing: RefCell::new(RegisterWorkerReply {
                class: household.class.chosen(),
                priority: UNRANKED,
            }),
            household,
            worker,
            broadcasts,
            connection,
            generation: Cell::default(),
            is_file_wrong: Cell::default(),
            reply: RefCell::default(),
        }))
    }

    fn request(
        papers: &Papers,
        database_info: DatabaseInfo,
        reply: ReplyPromise<RegisterWorkerReply>,
    ) -> RegisterWorkerRequest {
        let wrong_file = match papers.is_file_wrong.get() {
            Flag::On => Some(WRONG_FILE.into()),
            Flag::Off => None,
        };
        let standing = papers.standing.borrow().clone();
        let logs = papers.household.logs.get();
        let storage = papers.household.storage.get();
        let class = Class::coded(standing.class.class);
        let unsuitable = match papers.household.company.suits(class) {
            Suitability::Suitable => None,
            Suitability::Unplayable | Suitability::Lonely(_) => Some(UNSUITABLE.into()),
        };
        RegisterWorkerRequest {
            worker: papers.worker.clone(),
            initial_class: storage.class(logs.class(papers.household.class.chosen())),
            class: storage.class(logs.class(standing.class)),
            priority: standing.priority,
            generation: papers.generation.get(),
            distributor: papers.household.distributor.get(),
            ratekeeper: papers.household.ratekeeper.get(),
            blob_manager: papers.household.blob_manager.get(),
            blob_migrator: papers.household.blob_migrator.get(),
            encrypt_key_proxy: papers.household.key_proxy.get(),
            consistency_scan: papers.household.consistency_scan.get(),
            issues: wrong_file
                .into_iter()
                .chain(unsuitable)
                .chain(logs.issue().map(Into::into))
                .chain(offering::issue(storage).map(Into::into))
                .collect(),
            incompatible_peers: Vec::new(),
            reply,
            degraded: Flag::Off,
            last_seen_knobs: Some(Version::default()),
            knob_classes: Some(KnobClassSet {
                classes: Vec::new(),
            }),
            wants_database_info: match database_info {
                DatabaseInfo::Wanted => Flag::On,
                DatabaseInfo::Held => Flag::Off,
            },
            recovered_disk_files: Flag::On,
            broadcasts: papers.broadcasts.clone(),
            cluster: papers.household.cluster_id.get(),
        }
    }
}

impl Desk for Introduction {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.household.host()
    }

    fn cluster_file(&self) -> Operation<ClusterFile> {
        let file = &self.0.household.cluster_file;
        let current = self.0.connection.borrow().to_string();
        let stored = fs::read_to_string(file).unwrap_or_default();
        let is_current = stored
            .parse::<Cluster>()
            .is_ok_and(|stored| stored.to_string() == current);
        let checked = match is_current {
            true => ClusterFile::Matches,
            false => ClusterFile::Differs(Mismatch {
                file: file.display().to_string(),
                stored: stored.trim().to_owned(),
                current,
            }),
        };
        async { Ok(checked) }.boxed_local()
    }

    fn prepare(&self, generation: i64, file: &ClusterFile) {
        self.0.generation.set(generation);
        self.0.is_file_wrong.set(match file {
            ClusterFile::Matches => Flag::Off,
            ClusterFile::Differs(_) => Flag::On,
        });
    }

    fn controller(&self) -> Option<Uid> {
        self.0.household.controller_id()
    }

    fn particulars(&self) -> Particulars {
        let news = self.0.household.news.get();
        Particulars {
            informed_by: news.map_or(Uid::default(), |news| news.edition().controller),
            disk_files: DiskFiles::Recovered,
            cluster: self.0.household.cluster_id.get(),
        }
    }

    fn register(&self, database_info: DatabaseInfo) -> Operation<()> {
        let papers = self.0.clone();
        async move {
            let controller = papers.household.controller().ok_or(Fault::INTERNAL)?;
            let place = papers.household.host().place(&controller.register_worker);
            let network = papers.household.network.clone();
            let request = |reply| Self::request(&papers, database_info, reply);
            let reply = unless_gone(insist(network, place, request).await).await?;
            papers.reply.replace(Some(reply));
            Ok(())
        }
        .boxed_local()
    }

    fn accept(&self) -> String {
        let reply = self.0.reply.take().into_iter();
        reply.for_each(|reply| {
            self.0.household.priority.set(reply.priority.clone());
            *self.0.standing.borrow_mut() = reply;
        });
        let class = Class::coded(self.0.standing.borrow().class.class);
        let name = class.name();
        if self.0.household.company.suits(class) != Suitability::Suitable {
            let unsuitable = Event::new(Severity::Alarm, c"UnsuitableProcessClass")
                .unnamed()
                .detail(c"ProcessClass", name)
                .detail(c"Possible", PLAYABLE.map(Class::name).join(" "));
            self.host().report(unsuitable);
        }
        name.to_owned()
    }

    fn changed(&self) -> Operation<()> {
        let household = &self.0.household;
        let leader = household.foyer.leader.next_change();
        let cluster = household.cluster_id.next_change();
        let ratekeeper = household.ratekeeper.next_change();
        let scan = household.consistency_scan.next_change();
        let keys = household.key_proxy.next_change();
        let granules = household.blob_manager.next_change();
        let migration = household.blob_migrator.next_change();
        let distributor = household.distributor.next_change();
        let logs = household.logs.next_change();
        let storage = household.storage.next_change();
        select_all([
            leader,
            cluster,
            ratekeeper,
            scan,
            keys,
            granules,
            migration,
            distributor,
            logs,
            storage,
        ])
        .map(|(changed, ..)| changed)
        .boxed_local()
    }
}
