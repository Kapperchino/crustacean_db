#pragma once
#include <functional>
#include "CrustaceanInspection.h"
#include "fdbclient/BlobWorkerInterface.h"
#include "fdbclient/EncryptKeyProxyInterface.h"
#include "fdbserver/BlobManagerInterface.h"
#include "fdbserver/DataDistributorInterface.h"
#include "fdbserver/ServerDBInfo.actor.h"
#include "fdbserver/Status.actor.h"
#include "fdbserver/WorkerInterface.actor.h"

enum class CrustaceanDossier : int32_t { Storage, Log, CommitProxy, GrvProxy };

struct CrustaceanSubject {
	const WorkerInterface* worker;
	std::string id;
};

struct CrustaceanOverlays {
	JsonBuilderObject *quality = nullptr, *data = nullptr, *tenants = nullptr;
};

struct CrustaceanProxyWorkers {
	std::vector<Optional<WorkerDetails>> commit, grv;
};

using CrustaceanEvents = std::vector<TraceEventFields>;
using CrustaceanEventMap = std::map<std::string, TraceEventFields>;
using CrustaceanInquiry = std::function<Future<Value>()>;
using CrustaceanWorkerSeats = std::unordered_map<NetworkAddress, WorkerInterface>;

Value crustaceanEventsWire(const CrustaceanEvents&);

template <class Known, class Choose>
CrustaceanInquiry crustaceanEventsOf(Future<ErrorOr<Known>> known, Choose choose) {
	return [known, choose]() {
		return map(known, [choose](const ErrorOr<Known>& found) {
			if (!found.present()) {
				throw found.getError();
			}
			return crustaceanEventsWire(choose(found.get()));
		});
	};
}

Future<Optional<std::pair<WorkerEvents, std::set<std::string>>>> crustaceanLatestEvents(
    const std::vector<WorkerDetails>&,
    const std::string& event);
Future<std::vector<CrustaceanEventMap>> crustaceanDossiers(const std::vector<CrustaceanSubject>&, CrustaceanDossier);
Future<JsonBuilderObject> crustaceanRecoveryStatus(const Database&,
                                                   const WorkerInterface& controller,
                                                   CrustaceanNotebook,
                                                   int* stage);
Future<Optional<std::pair<int64_t, int64_t>>> crustaceanProtocols(const WorkerInterface& controller);
Future<JsonBuilderObject> crustaceanDataMovement(const WorkerInterface& distributor, int teamSize, int* copiesRemaining);
Future<JsonBuilderObject> crustaceanWorkload(const CrustaceanProxyWorkers&,
                                             const WorkerInterface& ratekeeper,
                                             CrustaceanNotebook,
                                             CrustaceanOverlays,
                                             CrustaceanInquiry storage);
Future<JsonBuilderObject> crustaceanPageCache(CrustaceanNotebook, CrustaceanInquiry storage, CrustaceanInquiry logs);
Future<JsonBuilderObject> crustaceanGranules(const Optional<BlobManagerInterface>&,
                                             const std::vector<BlobWorkerInterface>&,
                                             CrustaceanWorkerSeats,
                                             CrustaceanNotebook);
Future<JsonBuilderObject> crustaceanRestoration(const Database&, CrustaceanNotebook);
Future<KMSHealthStatus> crustaceanKeeperHealth(const Optional<EncryptKeyProxyInterface>&);
Future<JsonBuilderObject> crustaceanWiggleRounds(const Optional<DataDistributorInterface>&,
                                                 const DatabaseConfiguration&,
                                                 const Database&,
                                                 bool first,
                                                 CrustaceanNotebook);
