use crustacean_core::address::Contact;
use crustacean_native_coordinator::presence::stream;
use crustacean_native_network::{
    service::{Inbox, NoticeVacancy, Notices, Vacancy},
    station::NativeNetwork,
};
use crustacean_runtime::priority::Priority;
use crustacean_wire::{
    interface::{
        audit::TriggerAuditRequest,
        cluster::{
            ClientWorkersRequest, ClusterInterface, ForceRecoveryRequest, MoveShardRequest,
            RepairSystemDataRequest, SplitShardRequest, StatusRequest,
        },
        common::Void,
        coordination::ClientInfoRequest,
        database_info::ServerDbInfoRequest,
        master::ChangeCoordinatorsRequest,
        recruitment::{
            RecruitBlobWorkerRequest, RecruitFromConfigurationRequest,
            RecruitRemoteFromConfigurationRequest, RecruitStorageRequest,
        },
        worker::{
            BackupWorkerDoneRequest, ControllerInterface, EncryptionModeRequest, FailureWatch,
            GetWorkersRequest, RegisterMasterRequest, RegisterWorkerRequest, TLogRejoinRequest,
            UpdateWorkerHealthRequest,
        },
    },
    reply::ReplyPromise,
};

pub struct Switchboard {
    pub interface: ControllerInterface,
    pub inboxes: Inboxes,
}

pub struct Inboxes {
    pub databases: Inbox<ClientInfoRequest>,
    _unserved_monitoring: Inbox<ReplyPromise<Void>>,
    pub statuses: Inbox<StatusRequest>,
    pub greetings: Inbox<FailureWatch>,
    pub client_workers: Inbox<ClientWorkersRequest>,
    pub forced_recoveries: Inbox<ForceRecoveryRequest>,
    pub moves: Inbox<MoveShardRequest>,
    pub repairs: Inbox<RepairSystemDataRequest>,
    pub splits: Inbox<SplitShardRequest>,
    pub audits: Inbox<TriggerAuditRequest>,
    pub recruitments: Inbox<RecruitFromConfigurationRequest>,
    pub remote_recruitments: Inbox<RecruitRemoteFromConfigurationRequest>,
    pub storage: Inbox<RecruitStorageRequest>,
    pub blob_workers: Inbox<RecruitBlobWorkerRequest>,
    pub registrations: Inbox<RegisterWorkerRequest>,
    pub workers: Inbox<GetWorkersRequest>,
    pub masters: Inbox<RegisterMasterRequest>,
    pub database_infos: Inbox<ServerDbInfoRequest>,
    pub healths: Notices<UpdateWorkerHealthRequest>,
    pub rejoins: Inbox<TLogRejoinRequest>,
    pub backups: Inbox<BackupWorkerDoneRequest>,
    pub moved_coordinators: Inbox<ChangeCoordinatorsRequest>,
    pub encryption_modes: Inbox<EncryptionModeRequest>,
}

impl Switchboard {
    pub fn open(network: &NativeNetwork, own: Contact) -> Self {
        let databases = Vacancy::new(network, Priority::CLUSTER_CONTROLLER);
        let unserved_monitoring = Vacancy::new(network, Priority::FAILURE_MONITOR);
        let statuses = Vacancy::new(network, Priority::CLUSTER_CONTROLLER);
        let greetings = Vacancy::new(network, Priority::CLUSTER_CONTROLLER);
        let client_workers = Vacancy::new(network, Priority::CLUSTER_CONTROLLER);
        let forced_recoveries = Vacancy::new(network, Priority::CLUSTER_CONTROLLER);
        let moves = Vacancy::new(network, Priority::CLUSTER_CONTROLLER);
        let repairs = Vacancy::new(network, Priority::CLUSTER_CONTROLLER);
        let splits = Vacancy::new(network, Priority::CLUSTER_CONTROLLER);
        let audits = Vacancy::new(network, Priority::CLUSTER_CONTROLLER);
        let recruitments = Vacancy::new(network, Priority::CLUSTER_CONTROLLER_RECRUIT);
        let remote_recruitments = Vacancy::new(network, Priority::CLUSTER_CONTROLLER_RECRUIT);
        let storage = Vacancy::new(network, Priority::CLUSTER_CONTROLLER);
        let blob_workers = Vacancy::new(network, Priority::CLUSTER_CONTROLLER);
        let registrations = Vacancy::new(network, Priority::CLUSTER_CONTROLLER_WORKER);
        let workers = Vacancy::new(network, Priority::CLUSTER_CONTROLLER);
        let masters = Vacancy::new(network, Priority::CLUSTER_CONTROLLER_REGISTER);
        let database_infos = Vacancy::new(network, Priority::CLUSTER_CONTROLLER);
        let healths = NoticeVacancy::new(network, Priority::CLUSTER_CONTROLLER);
        let rejoins = Vacancy::new(network, Priority::MASTER_TLOG_REJOIN);
        let backups = Vacancy::new(network, Priority::CLUSTER_CONTROLLER);
        let moved_coordinators = Vacancy::new(network, Priority::DEFAULT_ENDPOINT);
        let encryption_modes = Vacancy::new(network, Priority::CLUSTER_CONTROLLER);
        let first = network.insert_adjacent(&[
            databases.stream,
            unserved_monitoring.stream,
            statuses.stream,
            greetings.stream,
            client_workers.stream,
            forced_recoveries.stream,
            moves.stream,
            repairs.stream,
            splits.stream,
            audits.stream,
            recruitments.stream,
            remote_recruitments.stream,
            storage.stream,
            blob_workers.stream,
            registrations.stream,
            workers.stream,
            masters.stream,
            database_infos.stream,
            healths.stream,
            rejoins.stream,
            backups.stream,
            moved_coordinators.stream,
            encryption_modes.stream,
        ])[0];
        let at = |place| first.adjusted(place);
        let stream = |place| stream(own)(at(place));
        let interface = ControllerInterface {
            client: ClusterInterface {
                open_database: stream(0),
                failure_monitoring: stream(1),
                database_status: stream(2),
                ping: stream(3),
                get_client_workers: stream(4),
                force_recovery: stream(5),
                move_shard: stream(6),
                repair_system_data: stream(7),
                split_shard: stream(8),
                trigger_audit: stream(9),
            },
            recruit: stream(10),
            recruit_remote: stream(11),
            recruit_storage: stream(12),
            recruit_blob_worker: stream(13),
            register_worker: stream(14),
            get_workers: stream(15),
            register_master: stream(16),
            get_database_info: stream(17),
            update_worker_health: stream(18),
            rejoin_log: stream(19),
            backup_worker_done: stream(20),
            change_coordinators: stream(21),
            get_encryption_mode: stream(22),
        };
        let inboxes = Inboxes {
            databases: databases.at(at(0)),
            _unserved_monitoring: unserved_monitoring.at(at(1)),
            statuses: statuses.at(at(2)),
            greetings: greetings.at(at(3)),
            client_workers: client_workers.at(at(4)),
            forced_recoveries: forced_recoveries.at(at(5)),
            moves: moves.at(at(6)),
            repairs: repairs.at(at(7)),
            splits: splits.at(at(8)),
            audits: audits.at(at(9)),
            recruitments: recruitments.at(at(10)),
            remote_recruitments: remote_recruitments.at(at(11)),
            storage: storage.at(at(12)),
            blob_workers: blob_workers.at(at(13)),
            registrations: registrations.at(at(14)),
            workers: workers.at(at(15)),
            masters: masters.at(at(16)),
            database_infos: database_infos.at(at(17)),
            healths: healths.at(at(18)),
            rejoins: rejoins.at(at(19)),
            backups: backups.at(at(20)),
            moved_coordinators: moved_coordinators.at(at(21)),
            encryption_modes: encryption_modes.at(at(22)),
        };
        Self { interface, inboxes }
    }
}

impl Inboxes {
    pub fn have_mail(&self) -> bool {
        [
            self.databases.has_mail(),
            self._unserved_monitoring.has_mail(),
            self.statuses.has_mail(),
            self.greetings.has_mail(),
            self.client_workers.has_mail(),
            self.forced_recoveries.has_mail(),
            self.moves.has_mail(),
            self.repairs.has_mail(),
            self.splits.has_mail(),
            self.audits.has_mail(),
            self.recruitments.has_mail(),
            self.remote_recruitments.has_mail(),
            self.storage.has_mail(),
            self.blob_workers.has_mail(),
            self.registrations.has_mail(),
            self.workers.has_mail(),
            self.masters.has_mail(),
            self.database_infos.has_mail(),
            self.healths.has_mail(),
            self.rejoins.has_mail(),
            self.backups.has_mail(),
            self.moved_coordinators.has_mail(),
            self.encryption_modes.has_mail(),
        ]
        .contains(&true)
    }
}
