#include "CrustaceanScrub.h"
#include "fdbclient/ManagementAPI.actor.h"
#include "fdbserver/Knobs.h"

using CrustaceanScrubServers = std::vector<StorageServerInterface>;
using CrustaceanPlaces = std::vector<IDDTxnProcessor::DDRangeLocations>;

static uint64_t encode(const KeyValueStoreType& engine) {
	return uint64_t(engine.storeType());
}
static uint64_t encode(const CrustaceanScrubServers& servers) {
	return reinterpret_cast<uint64_t>(new CrustaceanScrubServers(servers));
}
static uint64_t encode(const CrustaceanPlaces& places) {
	return reinterpret_cast<uint64_t>(new CrustaceanPlaces(places));
}
#include "flow/genericactors.actor.h"

struct CrustaceanExam {
	CrustaceanId audit;
	CrustaceanId owner;
	CrustaceanSpan keys;
	CrustaceanMoveIds targets;
	int32_t kind;
};
struct CrustaceanServerGroup {
	StorageServerInterface* const* first;
	size_t count;
};
struct CrustaceanServerGroups {
	const CrustaceanServerGroup* first;
	size_t count;
};
namespace {

template <class T>
std::unique_ptr<T> taken(uint64_t encoded) {
	return std::unique_ptr<T>(reinterpret_cast<T*>(encoded));
}

} // namespace

extern "C" {

void crustacean_office_close(CrustaceanMoveOffice* office) {
	delete office;
}
CrustaceanId crustacean_office_id(CrustaceanMoveOffice* office) {
	return toCrustacean(office->id);
}
DatabaseContext* crustacean_office_database(CrustaceanMoveOffice* office) {
	return office->cx.getPtr();
}
int32_t crustacean_office_is_enabled(CrustaceanMoveOffice* office) {
	return office->context->isDDEnabled();
}
uint64_t crustacean_work_start(struct CrustaceanWork*, CrustaceanCompletion);
void crustacean_office_employ(CrustaceanMoveOffice* office, CrustaceanWork* work) {
	office->background.send(CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_work_start(work, completion); }));
}
CrustaceanOperation* crustacean_office_servers(CrustaceanMoveOffice* office) {
	return toOperation(getStorageServers(office->cx));
}
CrustaceanOperation* crustacean_office_places(CrustaceanMoveOffice* office, CrustaceanSpan keys) {
	return toOperation(office->db->getSourceServerInterfacesForRange(toRange(keys)));
}
void crustacean_examinee_close(StorageServerInterface* server) {
	delete server;
}
CrustaceanId crustacean_examinee_id(StorageServerInterface* server) {
	return toCrustacean(server->id());
}
int32_t crustacean_examinee_role(StorageServerInterface* server) {
	return server->isTss();
}
CrustaceanOperation* crustacean_examinee_engine(StorageServerInterface* server) {
	ReplyPromise<KeyValueStoreType> answer;
	return toOperation(throwErrorOr(server->getKeyValueStoreType.getReplyUnlessFailedFor(answer, 2, 0)));
}
CrustaceanOperation* crustacean_examinee_examine(StorageServerInterface* server, const CrustaceanExam* exam) {
	AuditStorageRequest request(toId(exam->audit), toRange(exam->keys), AuditType(exam->kind));
	request.ddId = toId(exam->owner);
	request.targetServers = toIds(exam->targets);
	return toOperation(success(throwErrorOr(server->auditStorage.tryGetReply(request))));
}

void crustacean_servers_take(uint64_t servers,
                             void* context,
                             void (*visit)(void* context, StorageServerInterface*)) {
	auto found = taken<CrustaceanScrubServers>(servers);
	for (const auto& server : *found) {
		visit(context, new StorageServerInterface(server));
	}
}
void crustacean_places_take(uint64_t places,
                            void* context,
                            void (*visit)(void* context, CrustaceanSpan keys, CrustaceanServerGroups)) {
	auto found = taken<CrustaceanPlaces>(places);
	for (const auto& place : *found) {
		std::vector<std::vector<StorageServerInterface*>> groups;
		std::vector<CrustaceanServerGroup> views;
		groups.reserve(place.servers.size());
		for (const auto& [datacenter, servers] : place.servers) {
			auto& group = groups.emplace_back();
			for (const auto& server : servers) {
				group.push_back(new StorageServerInterface(server));
			}
			views.push_back({ group.data(), group.size() });
		}
		visit(context, toCrustacean(place.range), { views.data(), views.size() });
	}
}
void crustacean_audit_answer(CrustaceanMoveRequest* request, CrustaceanId audit, CrustaceanOutcome outcome) {
	auto& reply = static_cast<CrustaceanHeld<TriggerAuditRequest>*>(request)->held.reply;
	if (outcome.state == CrustaceanState::Failed) {
		reply.sendError(toError(outcome));
	} else {
		reply.send(toId(audit));
	}
}
}

CrustaceanAudits::CrustaceanAudits(UID id,
                                   Reference<IDDTxnProcessor> db,
                                   Reference<DDSharedContext> context,
                                   PromiseStream<Future<Void>> background)
  : background(background) {
	CrustaceanScrubRules rules{ SERVER_KNOBS->CONCURRENT_AUDIT_TASK_COUNT_MAX,
		                        SERVER_KNOBS->AUDIT_RETRY_COUNT_MAX,
		                        SERVER_KNOBS->AUDIT_STORAGE_RATE_PER_SERVER_MAX,
		                        SERVER_KNOBS->ENABLE_AUDIT_VERBOSE_TRACE,
		                        SERVER_KNOBS->PERSIST_FINISH_AUDIT_COUNT,
		                        CLIENT_KNOBS->KRM_GET_RANGE_LIMIT,
		                        CLIENT_KNOBS->KRM_GET_RANGE_LIMIT_BYTES,
		                        currentProtocolVersion().version() };
	desk = crustacean_desk_open(new CrustaceanMoveOffice{ id, db->context(), db, context, background }, &rules);
}

void CrustaceanAudits::resumeOnce() {
	if (!crustacean_desk_claim(desk)) {
		background.send(CrustaceanActor<Void>::run(
		    [&](CrustaceanCompletion c) { return crustacean_desk_resume(desk, c); }));
	}
}

Future<Void> CrustaceanAudits::handle(const TriggerAuditRequest& request) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion c) {
		CrustaceanScrubOrder order{ request.type, request.engineType.storeType(), toCrustacean(request.range) };
		return request.cancel
		           ? crustacean_desk_cancel(desk, request.type, toCrustacean(request.id), toRequest(request), c)
		           : crustacean_desk_request(desk, &order, toRequest(request), c);
	});
}
