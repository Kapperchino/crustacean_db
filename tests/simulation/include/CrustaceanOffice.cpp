#include "CrustaceanOffice.h"
#include "fdbserver/ClusterRecovery.actor.h"
#include "fdbserver/SingletonRoles.h"
#include "fdbserver/WaitFailure.h"
#include "flow/genericactors.actor.h"

Future<int64_t> getNextBMEpoch(ClusterControllerData* const& self);
void checkOutstandingRequests(ClusterControllerData* self);

namespace {

enum Holder : int32_t { Nobody, Appointee, Another };

struct Journal {
	const char *label, *recruitLabel, *dataCenterLabel, *milestones[6], *recruit, *recruited, *relieved, *lost;
};

struct Steward {
	static constexpr auto required = RecoveryState::ACCEPTING_COMMITS;
	static constexpr bool lingers = false;
	static constexpr bool halts = true;
	static constexpr bool recallable = true;

	static double throttle() { return SERVER_KNOBS->CC_THROTTLE_SINGLETON_RERECRUIT_INTERVAL; }
	static std::map<Optional<Standalone<StringRef>>, int> used(ClusterControllerData& cluster) {
		return cluster.getUsedIds();
	}
	static UID newId() { return deterministicRandom()->randomUniqueID(); }
	static CrustaceanOperation* charter(ClusterControllerData&) { return nullptr; }
	static Future<int64_t> epoch(ClusterControllerData&) { return Future<int64_t>(); }
	static bool licensed(ClusterControllerData&) { return true; }
	static Future<Void> licenseChange(ClusterControllerData&) { return Never(); }
	static Future<Void> revocation(ClusterControllerData&) { return Never(); }
	static void disband(ClusterControllerData&) {}
	template <class Interface>
	static void introduce(TraceEvent&, const Interface&) {}
	static void proclaimed(const ClusterControllerData&) {}
	static void buried(const ClusterControllerData&) {}
};

struct DataDistributor : Steward {
	static constexpr Journal journal{
		"DDID",
		"DDID",
		"DcID",
		{ nullptr, nullptr, nullptr, "CCStartDataDistributor", nullptr, "CCDataDistributorRecruitError" },
		"CCRecruitDataDistributor",
		"CCDataDistributorRecruited",
		"CCHaltDataDistributorAfterRecruit",
		"CCDataDistributorDied",
	};
	using Interface = DataDistributorInterface;
	using Singleton = DataDistributorSingleton;
	static constexpr auto role = ProcessClass::DataDistributor;
	static constexpr auto kind = ProcessClass::DataDistributorClass;
	static constexpr auto mandate = &ClusterControllerData::recruitDistributor;
	static constexpr auto recruiting = &ClusterControllerData::recruitingDistributorID;
	static constexpr auto publish = &ClusterControllerData::DBInfo::setDistributor;

	static const Optional<Interface>& holder(const ServerDBInfo& info) { return info.distributor; }
	static double reaction() { return SERVER_KNOBS->DD_FAILURE_TIME; }
	static Future<ErrorOr<Interface>> request(ClusterControllerData&, const WorkerInterface& worker, UID id, int64_t) {
		return worker.dataDistributor.getReplyUnlessFailedFor(
		    InitializeDataDistributorRequest(id), SERVER_KNOBS->WAIT_FOR_DISTRIBUTOR_JOIN_DELAY, 0);
	}
};

struct Ratekeeper : Steward {
	static constexpr Journal journal{
		"RKID",
		"RKID",
		"DcID",
		{ nullptr, nullptr, nullptr, "CCStartRatekeeper", nullptr, "CCRatekeeperRecruitError" },
		"CCRecruitRatekeeper",
		"CCRatekeeperRecruited",
		"CCHaltRatekeeperAfterRecruit",
		"CCRatekeeperDied",
	};
	using Interface = RatekeeperInterface;
	using Singleton = RatekeeperSingleton;
	static constexpr auto role = ProcessClass::Ratekeeper;
	static constexpr auto kind = ProcessClass::RatekeeperClass;
	static constexpr auto mandate = &ClusterControllerData::recruitRatekeeper;
	static constexpr auto recruiting = &ClusterControllerData::recruitingRatekeeperID;
	static constexpr auto publish = &ClusterControllerData::DBInfo::setRatekeeper;

	static const Optional<Interface>& holder(const ServerDBInfo& info) { return info.ratekeeper; }
	static double reaction() { return SERVER_KNOBS->RATEKEEPER_FAILURE_TIME; }
	static Future<ErrorOr<Interface>> request(ClusterControllerData&, const WorkerInterface& worker, UID id, int64_t) {
		return worker.ratekeeper.getReplyUnlessFailedFor(
		    InitializeRatekeeperRequest(id), SERVER_KNOBS->WAIT_FOR_RATEKEEPER_JOIN_DELAY, 0);
	}
};

struct ConsistencyScan : Steward {
	static constexpr Journal journal{
		"CKID",
		"CSID",
		"DcID",
		{ "CCMonitorConsistencyScanWaitingForRecovery",
		  "CCMonitorConsistencyScan",
		  "CCMonitorConsistencyScanStarting",
		  "CCStartConsistencyScan",
		  "CCConsistencyScanRecruitEmpty",
		  "CCConsistencyScanRecruitError" },
		"CCRecruitConsistencyScan",
		"CCConsistencyScanRecruited",
		"CCHaltConsistencyScanAfterRecruit",
		"CCMonitorConsistencyScanDied",
	};
	using Interface = ConsistencyScanInterface;
	using Singleton = ConsistencyScanSingleton;
	static constexpr auto role = ProcessClass::ConsistencyScan;
	static constexpr auto kind = ProcessClass::ConsistencyScanClass;
	static constexpr auto mandate = &ClusterControllerData::recruitConsistencyScan;
	static constexpr auto recruiting = &ClusterControllerData::recruitingConsistencyScanID;
	static constexpr auto publish = &ClusterControllerData::DBInfo::setConsistencyScan;
	static constexpr bool lingers = true;
	static constexpr bool halts = false;

	static double throttle() { return -1; }
	static const Optional<Interface>& holder(const ServerDBInfo& info) { return info.consistencyScan; }
	static double reaction() { return SERVER_KNOBS->CONSISTENCYSCAN_FAILURE_TIME; }
	static Future<ErrorOr<Interface>> request(ClusterControllerData&, const WorkerInterface& worker, UID id, int64_t) {
		return worker.consistencyScan.getReplyUnlessFailedFor(
		    InitializeConsistencyScanRequest(id), SERVER_KNOBS->WAIT_FOR_CONSISTENCYSCAN_JOIN_DELAY, 0);
	}
};

struct EncryptKeyProxy : Steward {
	static constexpr Journal journal{
		"Id",
		"Id",
		"DcId",
		{ nullptr, nullptr, nullptr, "CCEKP_Start", nullptr, "CCEKP_RecruitError" },
		"CCEKP_Recruit",
		"CCEKP_Recruited",
		"CCEKP_HaltAfterRecruit",
		nullptr,
	};

	static void introduce(TraceEvent& event, const EncryptKeyProxyInterface& proxy) {
		event.detail("ProcessId", proxy.locality.processId());
	}
	static void proclaimed(const ClusterControllerData& cluster) {
		TraceEvent("CCEKP_UpdateInf", cluster.id)
		    .detail("Id", cluster.db.serverInfo->get().client.encryptKeyProxy.get().id());
	}
	static void buried(const ClusterControllerData& cluster) { TraceEvent("CCEKP_Died", cluster.id); }
	using Interface = EncryptKeyProxyInterface;
	using Singleton = EncryptKeyProxySingleton;
	static constexpr auto required = RecoveryState::LOCKING_CSTATE;
	static constexpr auto role = ProcessClass::EncryptKeyProxy;
	static constexpr auto kind = ProcessClass::EncryptKeyProxyClass;
	static constexpr auto mandate = &ClusterControllerData::recruitEncryptKeyProxy;
	static constexpr auto recruiting = &ClusterControllerData::recruitingEncryptKeyProxyID;
	static constexpr auto publish = &ClusterControllerData::DBInfo::setEncryptKeyProxy;

	static double throttle() { return -1; }
	static std::map<Optional<Standalone<StringRef>>, int> used(ClusterControllerData& cluster) {
		std::map<Optional<Standalone<StringRef>>, int> used;
		cluster.updateKnownIds(&used);
		return used;
	}
	static CrustaceanOperation* charter(ClusterControllerData& cluster) {
		return toOperation(
		    map(cluster.encryptionAtRestMode.getFuture(), [](const EncryptionAtRestMode& mode) -> int64_t {
			    const bool configured = mode.isEncryptionEnabled() || SERVER_KNOBS->ENABLE_REST_KMS_COMMUNICATION;
			    if (!configured) {
				    TraceEvent("EKPNotConfigured").log();
			    }
			    return configured;
		    }));
	}
	static const Optional<Interface>& holder(const ServerDBInfo& info) { return info.client.encryptKeyProxy; }
	static double reaction() { return SERVER_KNOBS->ENCRYPT_KEY_PROXY_FAILURE_TIME; }
	static Future<ErrorOr<Interface>> request(ClusterControllerData& cluster,
	                                          const WorkerInterface& worker,
	                                          UID id,
	                                          int64_t) {
		InitializeEncryptKeyProxyRequest request(id);
		request.encryptMode = cluster.encryptionAtRestMode.getFuture().get();
		return worker.encryptKeyProxy.getReplyUnlessFailedFor(
		    request, SERVER_KNOBS->WAIT_FOR_ENCRYPT_KEY_PROXY_JOIN_DELAY, 0);
	}
};

struct BlobManager : Steward {
	static constexpr Journal journal{
		"BMID",
		"BMID",
		"DcID",
		{ nullptr, nullptr, nullptr, "CCStartBlobManager", nullptr, "CCBlobManagerRecruitError" },
		"CCRecruitBlobManager",
		"CCBlobManagerRecruited",
		"CCHaltBlobManagerAfterRecruit",
		"CCBlobManagerDied",
	};
	using Interface = BlobManagerInterface;
	using Singleton = BlobManagerSingleton;
	static constexpr auto role = ProcessClass::BlobManager;
	static constexpr auto kind = ProcessClass::BlobManagerClass;
	static constexpr auto mandate = &ClusterControllerData::recruitBlobManager;
	static constexpr auto recruiting = &ClusterControllerData::recruitingBlobManagerID;
	static constexpr auto publish = &ClusterControllerData::DBInfo::setBlobManager;
	static constexpr bool lingers = true;

	static Future<int64_t> epoch(ClusterControllerData& cluster) { return getNextBMEpoch(&cluster); }
	static bool licensed(ClusterControllerData& cluster) { return cluster.db.blobGranulesEnabled.get(); }
	static Future<Void> licenseChange(ClusterControllerData& cluster) {
		return cluster.db.blobGranulesEnabled.onChange();
	}
	static Future<Void> revocation(ClusterControllerData& cluster) { return licenseChange(cluster); }
	static void disband(ClusterControllerData& cluster) {
		const auto& manager = cluster.db.serverInfo->get().blobManager;
		Singleton(manager).haltBlobGranules(cluster, manager.get().locality.processId());
		if (cluster.db.blobRestoreEnabled.get()) {
			const auto& migrator = cluster.db.serverInfo->get().blobMigrator;
			BlobMigratorSingleton(migrator).halt(cluster, migrator.get().locality.processId());
		}
	}
	static const Optional<Interface>& holder(const ServerDBInfo& info) { return info.blobManager; }
	static double reaction() { return SERVER_KNOBS->BLOB_MANAGER_FAILURE_TIME; }
	static Future<ErrorOr<Interface>> request(ClusterControllerData&,
	                                          const WorkerInterface& worker,
	                                          UID id,
	                                          int64_t epoch) {
		return worker.blobManager.getReplyUnlessFailedFor(
		    InitializeBlobManagerRequest(id, epoch), SERVER_KNOBS->WAIT_FOR_BLOB_MANAGER_JOIN_DELAY, 0);
	}
};

struct BlobMigrator : Steward {
	static constexpr Journal journal{
		"MGID",
		"MGID",
		"DcID",
		{ nullptr, nullptr, nullptr, "CCStartBlobMigrator", nullptr, "CCBlobMigratorRecruitError" },
		"CCRecruitBlobMigrator",
		"CCBlobMigratorRecruited",
		"CCHaltBlobMigratorAfterRecruit",
		"CCBlobMigratorDied",
	};
	using Interface = BlobMigratorInterface;
	using Singleton = BlobMigratorSingleton;
	static constexpr auto role = ProcessClass::BlobMigrator;
	static constexpr auto kind = ProcessClass::BlobMigratorClass;
	static constexpr auto mandate = &ClusterControllerData::recruitBlobMigrator;
	static constexpr auto recruiting = &ClusterControllerData::recruitingBlobMigratorID;
	static constexpr auto publish = &ClusterControllerData::DBInfo::setBlobMigrator;
	static constexpr bool lingers = true;
	static constexpr bool halts = false;
	static constexpr bool recallable = false;

	static UID newId() { return BlobMigratorInterface::newId(); }
	static bool licensed(ClusterControllerData& cluster) {
		return cluster.db.blobGranulesEnabled.get() && cluster.db.blobRestoreEnabled.get();
	}
	static Future<Void> licenseChange(ClusterControllerData& cluster) {
		return cluster.db.blobGranulesEnabled.onChange() || cluster.db.blobRestoreEnabled.onChange();
	}
	static const Optional<Interface>& holder(const ServerDBInfo& info) { return info.blobMigrator; }
	static double reaction() { return SERVER_KNOBS->BLOB_MIGRATOR_FAILURE_TIME; }
	static Future<ErrorOr<Interface>> request(ClusterControllerData&, const WorkerInterface& worker, UID id, int64_t) {
		return worker.blobMigrator.getReplyUnlessFailedFor(
		    InitializeBlobMigratorRequest(id), SERVER_KNOBS->WAIT_FOR_BLOB_MANAGER_JOIN_DELAY, 0);
	}
};

template <class Post>
struct Bureau {
	explicit Bureau(ClusterControllerData* cluster) : cluster(*cluster) {}

	static Bureau& of(void* context) { return *static_cast<Bureau*>(context); }

	void note(int32_t milestone, int32_t code) const {
		if (const char* name = Post::journal.milestones[milestone]) {
			TraceEvent event(name, cluster.id);
			if (code != error_code_success) {
				event.error(Error::fromCode(code));
			}
		}
	}

	void noteRecruit(UID id) const {
		TraceEvent event(Post::journal.recruit, cluster.id);
		event.detail("Addr", nominee.interf.address()).detail(Post::journal.recruitLabel, id);
		if (epoch.isValid()) {
			event.detail("Epoch", epoch.get());
		}
	}

	const Optional<typename Post::Interface>& incumbent() const {
		return Post::holder(cluster.db.serverInfo->get());
	}

	CrustaceanGovernment government() const {
		const auto& info = cluster.db.serverInfo->get();
		const bool registered =
		    cluster.masterProcessId.present() && cluster.masterProcessId == info.master.locality.processId();
		return { registered, int32_t(info.recoveryState) };
	}

	Holder holder() const {
		const auto& current = incumbent();
		const bool appointed =
		    current.present() && appointee.present() && current.get().id() == appointee.get().id();
		return !current.present() ? Nobody : appointed ? Appointee : Another;
	}

	int32_t nominate() {
		try {
			auto used = Post::used(cluster);
			nominee = cluster
			              .getWorkerForRoleInDatacenter(cluster.clusterControllerDcId,
			                                            Post::role,
			                                            ProcessClass::NeverAssign,
			                                            cluster.db.config,
			                                            used)
			              .worker;
			return error_code_success;
		} catch (Error& e) {
			return e.code();
		}
	}

	CrustaceanOperation* groundwork() {
		epoch = Post::epoch(cluster);
		return epoch.isValid() ? toOperation(success(epoch)) : nullptr;
	}

	CrustaceanOperation* appoint() {
		const UID id = Post::newId();
		if (cluster.onMasterIsBetter(nominee, Post::role)) {
			nominee = cluster.id_worker[cluster.masterProcessId.get()].details;
		}
		cluster.*Post::recruiting = id;
		noteRecruit(id);
		auto reply = Post::request(cluster, nominee.interf, id, epoch.isValid() ? epoch.get() : 0);
		return toOperation(map(reply, [this](const ErrorOr<typename Post::Interface>& reply) -> int64_t {
			if (reply.present()) {
				appointee = reply.get();
			}
			return reply.present();
		}));
	}

	CrustaceanOperation* recall() {
		return toOperation(Post::recallable ? (cluster.*Post::mandate).onChange() : Future<Void>(Never()));
	}

	void accept() {
		(cluster.*Post::mandate).set(false);
		cluster.*Post::recruiting = appointee.get().id();
		TraceEvent event(Post::journal.recruited, cluster.id);
		event.detail("Addr", nominee.interf.address()).detail(Post::journal.label, appointee.get().id());
		Post::introduce(event, appointee.get());
	}

	void dismiss() {
		const auto& former = incumbent();
		if (cluster.id_worker.count(former.get().locality.processId())) {
			TraceEvent(Post::journal.relieved, cluster.id)
			    .detail(Post::journal.label, former.get().id())
			    .detail(Post::journal.dataCenterLabel, printable(cluster.clusterControllerDcId));
			typename Post::Singleton(former).halt(cluster, former.get().locality.processId());
		}
	}

	void adjourn() {
		nominee = WorkerDetails();
		appointee = Optional<typename Post::Interface>();
		epoch = Future<int64_t>();
	}

	CrustaceanOperation* failure() {
		Future<Void> failure = waitFailureClient(incumbent().get().waitFailure, Post::reaction());
		if (Post::lingers) {
			vigil = failure;
		}
		return toOperation(failure);
	}

	void proclaim() {
		(cluster.db.*Post::publish)(appointee.get());
		Post::proclaimed(cluster);
	}

	void bury() {
		if (Post::journal.lost) {
			TraceEvent(Post::journal.lost, cluster.id).detail(Post::journal.label, incumbent().get().id());
		}
		if (Post::halts) {
			const auto& lost = incumbent();
			typename Post::Singleton(lost).halt(cluster, lost.get().locality.processId());
		}
		cluster.db.clearInterf(Post::kind);
		Post::buried(cluster);
	}

	ClusterControllerData& cluster;
	WorkerDetails nominee;
	Optional<typename Post::Interface> appointee;
	Future<int64_t> epoch;
	Future<Void> vigil;
};

template <class Post>
Future<Void> keep(ClusterControllerData* cluster) {
	using Desk = Bureau<Post>;
	const double interlude = SERVER_KNOBS->ATTEMPT_RECRUITMENT_DELAY;
	const CrustaceanStewardship office{
		new Desk(cluster),
		[](void* context, int32_t milestone, int32_t code) { Desk::of(context).note(milestone, code); },
		[](void* context) { return Post::charter(Desk::of(context).cluster); },
		[](void* context) { return Desk::of(context).government(); },
		[](void* context) { return toOperation(Desk::of(context).cluster.db.serverInfo->onChange()); },
		[](void* context) -> int32_t { return Desk::of(context).holder(); },
		[](void* context) -> int32_t { return (Desk::of(context).cluster.*Post::mandate).get(); },
		[](void* context) { return Desk::of(context).recall(); },
		[](void* context) -> int32_t { return Post::licensed(Desk::of(context).cluster); },
		[](void* context) { return toOperation(Post::licenseChange(Desk::of(context).cluster)); },
		[](void* context) { return toOperation(Post::revocation(Desk::of(context).cluster)); },
		[](void* context) { return Desk::of(context).nominate(); },
		[](void* context) { return crustaceanBegin([&] { return Desk::of(context).groundwork(); }); },
		[](void* context) { return crustaceanBegin([&] { return Desk::of(context).appoint(); }); },
		[](void* context) { return crustaceanAttempt([&] { Desk::of(context).accept(); }); },
		[](void* context) { return crustaceanAttempt([&] { Desk::of(context).dismiss(); }); },
		[](void* context) { return crustaceanAttempt([&] { Desk::of(context).proclaim(); }); },
		[](void* context) { checkOutstandingRequests(&Desk::of(context).cluster); },
		[](void* context) { Desk::of(context).adjourn(); },
		[](void* context) { return crustaceanBegin([&] { return Desk::of(context).failure(); }); },
		[](void* context) { return crustaceanAttempt([&] { Desk::of(context).bury(); }); },
		[](void* context) { return crustaceanAttempt([&] { Post::disband(Desk::of(context).cluster); }); },
		[](void* context) { delete &Desk::of(context); },
		{ int32_t(Post::required),
		  std::max<int>(interlude / FLOW_KNOBS->LOW_PRIORITY_MAX_DELAY, FLOW_KNOBS->LOW_PRIORITY_DELAY_COUNT),
		  SERVER_KNOBS->WAIT_FOR_GOOD_RECRUITMENT_DELAY,
		  interlude,
		  Post::throttle() },
	};
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_keep_office(office, completion); });
}

} // namespace

Future<Void> crustaceanKeepDataDistributor(ClusterControllerData* cluster) {
	return keep<DataDistributor>(cluster);
}
Future<Void> crustaceanKeepRatekeeper(ClusterControllerData* cluster) {
	return keep<Ratekeeper>(cluster);
}
Future<Void> crustaceanKeepConsistencyScan(ClusterControllerData* cluster) {
	return keep<ConsistencyScan>(cluster);
}
Future<Void> crustaceanKeepEncryptKeyProxy(ClusterControllerData* cluster) {
	return keep<EncryptKeyProxy>(cluster);
}
Future<Void> crustaceanKeepBlobManager(ClusterControllerData* cluster) {
	return keep<BlobManager>(cluster);
}
Future<Void> crustaceanKeepBlobMigrator(ClusterControllerData* cluster) {
	return keep<BlobMigrator>(cluster);
}
