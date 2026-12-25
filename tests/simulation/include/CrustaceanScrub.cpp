#include "CrustaceanScrub.h"
#include "fdbclient/AuditUtils.actor.h"
#include "fdbclient/ManagementAPI.actor.h"
#include "fdbserver/Knobs.h"

using CrustaceanAuditStates = std::vector<AuditStorageState>;
using CrustaceanScrubServers = std::vector<StorageServerInterface>;
using CrustaceanPlaces = std::vector<IDDTxnProcessor::DDRangeLocations>;

static uint64_t encode(const UID& id) {
	return reinterpret_cast<uint64_t>(new UID(id));
}
static uint64_t encode(const KeyValueStoreType& engine) {
	return uint64_t(engine.storeType());
}
static uint64_t encode(const CrustaceanAuditStates& states) {
	return reinterpret_cast<uint64_t>(new CrustaceanAuditStates(states));
}
static uint64_t encode(const CrustaceanScrubServers& servers) {
	return reinterpret_cast<uint64_t>(new CrustaceanScrubServers(servers));
}
static uint64_t encode(const CrustaceanPlaces& places) {
	return reinterpret_cast<uint64_t>(new CrustaceanPlaces(places));
}
static uint64_t encode(const AuditGetKeyServersRes& census) {
	return reinterpret_cast<uint64_t>(new AuditGetKeyServersRes(census));
}
static uint64_t encode(const AuditGetServerKeysRes& property) {
	return reinterpret_cast<uint64_t>(new AuditGetServerKeysRes(property));
}

#include "flow/genericactors.actor.h"

struct CrustaceanScrubRecord {
	CrustaceanId id;
	CrustaceanId owner;
	CrustaceanSpan keys;
	int32_t kind;
	int32_t engine;
	int32_t phase;
};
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
struct CrustaceanReview {
	CrustaceanOperation* released;
	CrustaceanOperation* coverage;
};
struct CrustaceanExtent {
	CrustaceanSpan keys;
	int64_t version;
	int64_t bytes;
};
struct CrustaceanHolding {
	CrustaceanId server;
	CrustaceanShardSpans keys;
};
struct CrustaceanHoldings {
	const CrustaceanHolding* first;
	size_t count;
};

namespace {

using KeepHoldings = void (*)(void* context, CrustaceanExtent, CrustaceanHoldings);

template <class T>
std::unique_ptr<T> taken(uint64_t encoded) {
	return std::unique_ptr<T>(reinterpret_cast<T*>(encoded));
}

MoveKeyLockInfo toLock(const CrustaceanLease& lease) {
	MoveKeyLockInfo lock;
	lock.prevOwner = toId(lease.previousOwner);
	lock.myOwner = toId(lease.owner);
	lock.prevWrite = toId(lease.previousWrite);
	return lock;
}

AuditStorageState toState(const CrustaceanScrubRecord& record) {
	AuditStorageState state(toId(record.id), toRange(record.keys), AuditType(record.kind));
	state.ddId = toId(record.owner);
	state.engineType = KeyValueStoreType(KeyValueStoreType::StoreType(record.engine));
	state.setPhase(AuditPhase(record.phase));
	return state;
}
CrustaceanScrubRecord toRecord(const AuditStorageState& state) {
	return { toCrustacean(state.id), toCrustacean(state.ddId),       toCrustacean(state.range),
		     int32_t(state.type),    state.engineType.storeType(), int32_t(state.phase) };
}

std::vector<CrustaceanSpan> toSpans(const std::vector<KeyRange>& ranges) {
	std::vector<CrustaceanSpan> spans;
	for (const auto& range : ranges) {
		spans.push_back(toCrustacean(range));
	}
	return spans;
}

struct Held {
	std::vector<std::vector<CrustaceanSpan>> spans;
	std::vector<CrustaceanHolding> holdings;

	void add(const UID& server, const std::vector<KeyRange>& ranges) {
		spans.push_back(toSpans(ranges));
		holdings.push_back({ toCrustacean(server), { spans.back().data(), spans.back().size() } });
	}
};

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
CrustaceanOperation* crustacean_office_resume(CrustaceanMoveOffice* office, CrustaceanLease lease) {
	return toOperation(initAuditMetadata(office->cx,
	                                     toLock(lease),
	                                     office->context->isDDEnabled(),
	                                     office->id,
	                                     SERVER_KNOBS->PERSIST_FINISH_AUDIT_COUNT));
}
CrustaceanOperation* crustacean_office_begin(CrustaceanMoveOffice* office,
                                             const CrustaceanScrubRecord* record,
                                             CrustaceanLease lease) {
	return toOperation(persistNewAuditState(
	    office->cx, toState(*record), toLock(lease), office->context->isDDEnabled()));
}
CrustaceanOperation* crustacean_office_save(CrustaceanMoveOffice* office,
                                            const CrustaceanScrubRecord* record,
                                            CrustaceanLease lease,
                                            const char* occasion) {
	return toOperation(persistAuditState(
	    office->cx, toState(*record), occasion, toLock(lease), office->context->isDDEnabled()));
}
CrustaceanOperation* crustacean_office_withdraw(CrustaceanMoveOffice* office, int32_t kind, CrustaceanId audit) {
	return toOperation(cancelAuditMetadata(office->cx, AuditType(kind), toId(audit)));
}
void crustacean_office_prune(CrustaceanMoveOffice* office, int32_t kind, CrustaceanId latest) {
	office->background.send(clearAuditMetadataForType(
	    office->cx, AuditType(kind), toId(latest), SERVER_KNOBS->PERSIST_FINISH_AUDIT_COUNT));
}
CrustaceanOperation* crustacean_office_note(CrustaceanMoveOffice* office, const CrustaceanScrubRecord* record) {
	return toOperation(persistAuditStateByRange(office->cx, toState(*record)));
}
CrustaceanOperation* crustacean_office_progress(CrustaceanMoveOffice* office,
                                                int32_t kind,
                                                CrustaceanId audit,
                                                CrustaceanSpan keys) {
	return toOperation(getAuditStateByRange(office->cx, AuditType(kind), toId(audit), toRange(keys)));
}
CrustaceanOperation* crustacean_office_progress_on(CrustaceanMoveOffice* office,
                                                   CrustaceanId server,
                                                   int32_t kind,
                                                   CrustaceanId audit,
                                                   CrustaceanSpan keys) {
	return toOperation(
	    getAuditStateByServer(office->cx, AuditType(kind), toId(audit), toId(server), toRange(keys)));
}
CrustaceanOperation* crustacean_office_coverage(CrustaceanMoveOffice* office,
                                                int32_t kind,
                                                CrustaceanId audit,
                                                CrustaceanSpan keys) {
	return toOperation(
	    checkAuditProgressCompleteByRange(office->cx, AuditType(kind), toId(audit), toRange(keys)));
}
CrustaceanReview crustacean_office_coverage_on(CrustaceanMoveOffice* office,
                                               CrustaceanId server,
                                               int32_t kind,
                                               CrustaceanId audit,
                                               CrustaceanSpan keys) {
	auto budget = std::make_shared<AsyncVar<int>>(0);
	CrustaceanOperation* released = toOperation(budget->onChange());
	return { released,
		     toOperation(checkAuditProgressCompleteByServer(
		         office->cx, AuditType(kind), toId(audit), toRange(keys), toId(server), budget)) };
}
CrustaceanOperation* crustacean_office_servers(CrustaceanMoveOffice* office) {
	return toOperation(getStorageServers(office->cx));
}
CrustaceanOperation* crustacean_office_places(CrustaceanMoveOffice* office, CrustaceanSpan keys) {
	return toOperation(office->db->getSourceServerInterfacesForRange(toRange(keys)));
}
CrustaceanOperation* crustacean_office_is_removed(CrustaceanMoveOffice* office, CrustaceanId server) {
	return toOperation(checkStorageServerRemoved(office->cx, toId(server)));
}
CrustaceanOperation* crustacean_office_key_servers(CrustaceanMoveOffice* office,
                                                   CrustaceanMoveTransaction* transaction,
                                                   CrustaceanSpan keys) {
	return toOperation(getShardMapFromKeyServers(office->id, transaction->native(), toRange(keys)));
}
CrustaceanOperation* crustacean_office_server_keys(CrustaceanMoveTransaction* transaction,
                                                   CrustaceanId server,
                                                   CrustaceanSpan keys) {
	return toOperation(getThisServerKeysFromServerKeys(toId(server), transaction->native(), toRange(keys)));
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

CrustaceanId crustacean_id_take(uint64_t id) {
	return toCrustacean(*taken<UID>(id));
}
void crustacean_records_take(uint64_t records, void* context, void (*visit)(void* context, CrustaceanScrubRecord)) {
	auto found = taken<CrustaceanAuditStates>(records);
	for (const auto& state : *found) {
		visit(context, toRecord(state));
	}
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
void crustacean_census_take(uint64_t census, void* context, KeepHoldings visit) {
	auto found = taken<AuditGetKeyServersRes>(census);
	Held held;
	for (const auto& [server, ranges] : found->rangeOwnershipMap) {
		held.add(server, ranges);
	}
	visit(context,
	      { toCrustacean(found->completeRange), found->readAtVersion, found->readBytes },
	      { held.holdings.data(), held.holdings.size() });
}
void crustacean_property_take(uint64_t property, void* context, KeepHoldings visit) {
	auto found = taken<AuditGetServerKeysRes>(property);
	Held held;
	held.add(found->serverId, found->ownRanges);
	visit(context,
	      { toCrustacean(found->completeRange), found->readAtVersion, found->readBytes },
	      { held.holdings.data(), held.holdings.size() });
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
		                        SERVER_KNOBS->ENABLE_AUDIT_VERBOSE_TRACE };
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
