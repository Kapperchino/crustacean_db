#include "CrustaceanSnapshots.h"
#include "CrustaceanMoveTransaction.h"
#include "CrustaceanMoves.h"
#include "fdbclient/ManagementAPI.actor.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/QuietDatabase.h"
#include "fdbserver/WaitFailure.h"
#include "fdbserver/WorkerInterface.actor.h"

using CrustaceanWorkers = std::vector<WorkerDetails>;
using CrustaceanProcesses = std::vector<NetworkAddress>;

static uint64_t encode(const CrustaceanWorkers& workers) {
	return reinterpret_cast<uint64_t>(new CrustaceanWorkers(workers));
}
static uint64_t encode(const CrustaceanProcesses& processes) {
	return reinterpret_cast<uint64_t>(new CrustaceanProcesses(processes));
}

#include "flow/genericactors.actor.h"

struct CrustaceanSnapshotRules {
	double longest;
	double remembered;
	double firstBackoff;
	int64_t retries;
	int32_t storageTolerance;
	int32_t coordinatorTolerance;
	int32_t everyone;
};
struct CrustaceanMoveAddress {
	uint8_t host[16];
	int32_t length;
	uint16_t port;
	uint16_t flags;
};
struct CrustaceanDepot {
	CrustaceanId id;
	CrustaceanMoveAddress address;
	const CrustaceanKey* datacenter;
};
struct CrustaceanStaff {
	WorkerInterface* worker;
	CrustaceanMoveAddress address;
	CrustaceanMoveAddress otherAddress;
	int32_t calling;
};

namespace {

enum class Calling : int32_t { Storage, Log, Other };
enum class Pops : int32_t { Held, Released };

const StringRef parts[] = { "storage"_sr, "tlog"_sr, "coord"_sr };

template <class T>
std::unique_ptr<T> taken(uint64_t encoded) {
	return std::unique_ptr<T>(reinterpret_cast<T*>(encoded));
}

CrustaceanMoveAddress toAddress(const NetworkAddress& address) {
	CrustaceanMoveAddress raw{ {}, sizeof(uint32_t), address.port, address.flags };
	if (address.isV6()) {
		raw.length = sizeof(raw.host);
		memcpy(raw.host, address.ip.toV6().data(), sizeof(raw.host));
	} else {
		uint32_t host = bigEndian32(address.ip.toV4());
		memcpy(raw.host, &host, sizeof(host));
	}
	return raw;
}
CrustaceanMoveAddress toAddress(const Optional<NetworkAddress>& address) {
	return address.present() ? toAddress(address.get()) : CrustaceanMoveAddress{};
}

Calling toCalling(const ProcessClass& processClass) {
	switch (processClass.classType()) {
	case ProcessClass::StorageClass:
		return Calling::Storage;
	case ProcessClass::TransactionClass:
	case ProcessClass::LogClass:
		return Calling::Log;
	default:
		return Calling::Other;
	}
}

template <class Request>
Future<Void> confirmed(const RequestStream<Request>& stream, const Request& request) {
	return throwErrorOr(stream.tryGetReply(request));
}

} // namespace

extern "C" {

void crustacean_studio_close(CrustaceanStudio* studio) {
	delete studio;
}
CrustaceanSnapshotRules crustacean_studio_rules() {
	return { SERVER_KNOBS->SNAP_CREATE_MAX_TIMEOUT,
		     SERVER_KNOBS->SNAP_MINIMUM_TIME_GAP,
		     FLOW_KNOBS->PREVENT_FAST_SPIN_DELAY,
		     SERVER_KNOBS->SNAP_NETWORK_FAILURE_RETRY_LIMIT,
		     int32_t(SERVER_KNOBS->MAX_STORAGE_SNAPSHOT_FAULT_TOLERANCE),
		     int32_t(SERVER_KNOBS->MAX_COORDINATOR_SNAPSHOT_FAULT_TOLERANCE),
		     SERVER_KNOBS->SNAPSHOT_ALL_STATEFUL_PROCESSES };
}
int32_t crustacean_studio_switch(CrustaceanStudio* studio, int32_t wanted, CrustaceanId snapshot) {
	return studio->distribution->setDDEnabled(wanted, toId(snapshot));
}
CrustaceanOperation* crustacean_studio_recovery(CrustaceanStudio* studio) {
	return toOperation(studio->db->onChange());
}
DatabaseContext* crustacean_studio_open_database(CrustaceanStudio* studio) {
	return openDBOnServer(studio->db, TaskPriority::DefaultDelay, LockAware::True).extractPtr();
}
void crustacean_studio_logs(CrustaceanStudio* studio, void* context, void (*visit)(void* context, TLogInterface*)) {
	for (const auto& log : studio->db->get().logSystemConfig.allLocalLogs(false)) {
		visit(context, new TLogInterface(log));
	}
}
CrustaceanOperation* crustacean_studio_team_size(CrustaceanMoveTransaction* transaction) {
	return toOperation(map(getDatabaseConfiguration(transaction->native()),
	                       [](const DatabaseConfiguration& found) -> int { return found.storageTeamSize; }));
}
CrustaceanOperation* crustacean_studio_depot(CrustaceanKey listing,
                                             void* context,
                                             void (*visit)(void* context, const CrustaceanDepot*)) {
	try {
		StorageServerInterface server = decodeServerListValue(toRef(listing));
		Optional<Key> datacenter = server.locality.dcId();
		CrustaceanKey name = datacenter.present() ? toCrustacean(datacenter.get()) : CrustaceanKey{};
		CrustaceanDepot depot{ toCrustacean(server.id()),
			                   toAddress(server.address()),
			                   datacenter.present() ? &name : nullptr };
		visit(context, &depot);
		return toOperation(Future<Void>(Void()));
	} catch (Error& error) {
		return toOperation(Future<Void>(error));
	}
}
CrustaceanOperation* crustacean_studio_staff(CrustaceanStudio* studio) {
	return toOperation(getWorkers(studio->db));
}
void crustacean_staff_take(uint64_t staff, void* context, void (*visit)(void* context, const CrustaceanStaff*)) {
	auto found = taken<CrustaceanWorkers>(staff);
	for (const auto& details : *found) {
		CrustaceanStaff one{ new WorkerInterface(details.interf),
			                 toAddress(details.interf.address()),
			                 toAddress(details.interf.secondaryAddress()),
			                 int32_t(toCalling(details.processClass)) };
		visit(context, &one);
	}
}
void crustacean_studio_main_datacenter(CrustaceanStudio* studio,
                                       void* context,
                                       void (*visit)(void* context, CrustaceanKey)) {
	Optional<Key> datacenter = studio->db->get().master.locality.dcId();
	if (datacenter.present()) {
		visit(context, toCrustacean(datacenter.get()));
	}
}
CrustaceanOperation* crustacean_studio_coordinators(CrustaceanKey connection) {
	try {
		ClusterConnectionString cluster(toRef(connection).toString());
		return toOperation(cluster.tryResolveHostnames());
	} catch (Error& error) {
		return toOperation(Future<Void>(error));
	}
}
void crustacean_addresses_take(uint64_t addresses, void* context, void (*visit)(void* context, CrustaceanMoveAddress)) {
	auto found = taken<CrustaceanProcesses>(addresses);
	for (const auto& address : *found) {
		visit(context, toAddress(address));
	}
}

void crustacean_snapshot_log_close(TLogInterface* log) {
	delete log;
}
CrustaceanMoveAddress crustacean_snapshot_log_address(TLogInterface* log) {
	return toAddress(log->address());
}
CrustaceanOperation* crustacean_snapshot_log_set_pops(TLogInterface* log, int32_t wanted, CrustaceanId snapshot) {
	return toOperation(Pops(wanted) == Pops::Held
	                       ? confirmed(log->disablePopRequest, TLogDisablePopRequest(toId(snapshot)))
	                       : confirmed(log->enablePopRequest, TLogEnablePopRequest(toId(snapshot))));
}

void crustacean_worker_close(WorkerInterface* worker) {
	delete worker;
}
CrustaceanOperation* crustacean_worker_capture(WorkerInterface* worker,
                                               int32_t part,
                                               CrustaceanKey payload,
                                               CrustaceanId snapshot) {
	WorkerSnapRequest request;
	request.snapPayload = StringRef(request.arena, toRef(payload));
	request.snapUID = toId(snapshot);
	request.role = parts[part];
	return toOperation(confirmed(worker->workerSnapReq, request));
}
void crustacean_snapshot_answer(CrustaceanMoveRequest* request, CrustaceanOutcome outcome) {
	auto& reply = static_cast<CrustaceanHeld<DistributorSnapRequest>*>(request)->held.reply;
	if (outcome.state == CrustaceanState::Failed) {
		reply.sendError(toError(outcome));
	} else {
		reply.send(Void());
	}
}

CrustaceanOutcome crustacean_cache_open(CrustaceanKey listing) {
	return attempted([&] {
		auto cache = std::make_unique<StorageServerInterface>();
		BinaryReader reader{ toRef(listing), IncludeVersion() };
		reader >> *cache;
		return cache.release();
	});
}
void crustacean_cache_close(StorageServerInterface* cache) {
	delete cache;
}
CrustaceanOperation* crustacean_cache_loss(StorageServerInterface* cache) {
	return toOperation(waitFailureClient(cache->waitFailure));
}
}
