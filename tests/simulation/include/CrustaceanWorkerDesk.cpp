#include "CrustaceanWorkerDesk.h"
#include "CrustaceanAttempt.h"
#include "CrustaceanItems.h"
#include "fdbrpc/FlowTransport.h"
#include "fdbserver/Knobs.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

struct CrustaceanWorkerText {
	const char* first;
	size_t count;

	CrustaceanWorkerText(const std::string& text) : first(text.data()), count(text.size()) {}
};
struct CrustaceanWorkerMismatch {
	CrustaceanWorkerText file, stored, current;
};
struct CrustaceanWorkerMismatches {
	void* collected;
	void (*collect)(void* collected, CrustaceanWorkerMismatch);
};
struct CrustaceanWorkerParticulars {
	UID informedBy, cluster;
	int32_t recovered, hasCluster;
};

class CrustaceanWorkerDesk : NonCopyable {
public:
	explicit CrustaceanWorkerDesk(const CrustaceanWorkerSubjects& subjects)
	  : subjects(subjects), processClass(subjects.initialClass) {}

	Future<bool> matches() {
		storedConnection = ClusterConnectionString();
		return subjects.clusterFile ? subjects.clusterFile->upToDate(storedConnection) : Future<bool>(true);
	}

	void compare(CrustaceanWorkerMismatches mismatches) const {
		const std::string file = subjects.clusterFile->toString();
		const std::string stored = storedConnection.toString();
		const std::string current = subjects.clusterFile->getConnectionString().toString();
		mismatches.collect(mismatches.collected, { file, stored, current });
	}

	void prepare(Generation generation, bool wrongClusterFile) {
		const auto& blobManager = subjects.blobManager->get();
		const auto& localConfig = subjects.localConfig;
		RegisterWorkerRequest prepared(
		    subjects.worker,
		    subjects.initialClass,
		    processClass,
		    subjects.priority->get(),
		    generation,
		    subjects.distributor->get(),
		    subjects.ratekeeper->get(),
		    blobManager.present() ? blobManager.get().second : Optional<BlobManagerInterface>(),
		    subjects.blobMigrator->get(),
		    subjects.encryptKeyProxy->get(),
		    subjects.consistencyScan->get(),
		    subjects.degraded->get(),
		    localConfig.isValid() ? localConfig->lastSeenVersion() : Optional<Version>(),
		    localConfig.isValid() ? localConfig->configClassSet() : Optional<ConfigClassSet>(),
		    subjects.recoveredDiskFiles.isSet(),
		    subjects.configBroadcast,
		    subjects.clusterId->get());
		for (const auto& issue : subjects.issues->get()) {
			prepared.issues.push_back_deep(prepared.issues.arena(), issue);
		}
		if (wrongClusterFile) {
			prepared.issues.push_back_deep(prepared.issues.arena(), "incorrect_cluster_file_contents"_sr);
		}
		prepared.incompatiblePeers = lastingIncompatiblePeers();
		request = prepared;
	}

	Optional<UID> controller() const {
		const auto& controller = subjects.controller->get();
		return controller.present() ? controller.get().id() : Optional<UID>();
	}

	CrustaceanWorkerParticulars particulars() const {
		const auto cluster = subjects.clusterId->get();
		return { subjects.database->get().clusterInterface.id(),
			     cluster.orDefault(UID()),
			     subjects.recoveredDiskFiles.isSet(),
			     cluster.present() };
	}

	Future<Void> enroll(bool wantsDatabaseInfo) {
		RegisterWorkerRequest sent = std::exchange(request, Optional<RegisterWorkerRequest>()).get();
		sent.requestDbInfo = wantsDatabaseInfo;
		return map(brokenPromiseToNever(subjects.controller->get().get().registerWorker.getReply(sent)),
		           [this](const RegisterWorkerReply& received) {
			           reply = received;
			           return Void();
		           });
	}

	std::string accept() {
		processClass = reply.processClass;
		subjects.priority->set(reply.priorityInfo);
		return processClass.toString();
	}

	Future<Void> changed() const {
		const auto& recovered = subjects.recoveredDiskFiles;
		return subjects.controller->onChange() || subjects.distributor->onChange() ||
		       subjects.ratekeeper->onChange() || subjects.consistencyScan->onChange() ||
		       subjects.blobManager->onChange() || subjects.blobMigrator->onChange() ||
		       subjects.encryptKeyProxy->onChange() || subjects.degraded->onChange() ||
		       FlowTransport::transport().onIncompatibleChanged() || subjects.issues->onChange() ||
		       (recovered.isSet() ? Never() : recovered.getFuture()) || subjects.clusterId->onChange();
	}

private:
	static std::vector<NetworkAddress> lastingIncompatiblePeers() {
		std::vector<NetworkAddress> found;
		auto peers = FlowTransport::transport().getIncompatiblePeers();
		for (auto peer = peers->begin(); peer != peers->end();) {
			const bool lasting = now() - peer->second.second > FLOW_KNOBS->INCOMPATIBLE_PEER_DELAY_BEFORE_LOGGING;
			if (lasting) {
				found.push_back(peer->first);
			}
			peer = lasting ? peers->erase(peer) : std::next(peer);
		}
		return found;
	}

	CrustaceanWorkerSubjects subjects;
	ProcessClass processClass;
	ClusterConnectionString storedConnection;
	Optional<RegisterWorkerRequest> request;
	RegisterWorkerReply reply;
};

extern "C" {
uint64_t crustacean_worker_register(CrustaceanWorkerDesk*, double unknownControllerTimeout, CrustaceanCompletion);

CrustaceanOperation* crustacean_worker_desk_matches(CrustaceanWorkerDesk* desk) {
	return crustaceanBegin([=] {
		return toOperation(map(desk->matches(), [](const bool& matches) -> int { return matches; }));
	});
}
void crustacean_worker_desk_compare(const CrustaceanWorkerDesk* desk, CrustaceanWorkerMismatches mismatches) {
	desk->compare(mismatches);
}
void crustacean_worker_desk_prepare(CrustaceanWorkerDesk* desk, int64_t generation, int32_t wrongClusterFile) {
	desk->prepare(generation, wrongClusterFile);
}
int32_t crustacean_worker_desk_controller(const CrustaceanWorkerDesk* desk, UID* id) {
	const auto controller = desk->controller();
	*id = controller.orDefault(UID());
	return controller.present();
}
void crustacean_worker_desk_particulars(const CrustaceanWorkerDesk* desk, CrustaceanWorkerParticulars* particulars) {
	*particulars = desk->particulars();
}
CrustaceanOperation* crustacean_worker_desk_enroll(CrustaceanWorkerDesk* desk, int32_t wantsDatabaseInfo) {
	return crustaceanBegin([=] { return toOperation(desk->enroll(wantsDatabaseInfo)); });
}
void* crustacean_worker_desk_accept(CrustaceanWorkerDesk* desk) {
	return new Standalone<StringRef>(desk->accept());
}
CrustaceanOperation* crustacean_worker_desk_changed(const CrustaceanWorkerDesk* desk) {
	return toOperation(desk->changed());
}
void crustacean_worker_desk_destroy(CrustaceanWorkerDesk* desk) {
	delete desk;
}
}

Future<Void> crustaceanWorkerRegister(const CrustaceanWorkerSubjects& subjects) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_worker_register(
		    new CrustaceanWorkerDesk(subjects), SERVER_KNOBS->UNKNOWN_CC_TIMEOUT, completion);
	});
}
