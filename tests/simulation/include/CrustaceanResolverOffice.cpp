#include "CrustaceanFlow.h"
#include "CrustaceanIncoming.h"
#include "CrustaceanMemoryStore.h"
#include "CrustaceanMetadata.h"
#include "CrustaceanResolver.h"
#include "fdbclient/GetEncryptCipherKeys.h"
#include "fdbserver/WaitFailure.h"
#include "fdbserver/WorkerInterface.actor.h"
#include "flow/ActorCollection.h"

struct CrustaceanResolverWork;

enum class CrustaceanResolverSummons : uint32_t { Work, Failure, State };

struct CrustaceanResolverPage {
	size_t rows;
	int64_t bytes;
};

struct CrustaceanResolverPart {
	TxnStateRequest request;
};

struct CrustaceanResolverOffice : NonCopyable {
	struct Room {
		Reference<CrustaceanResolver> resolver;
		ActorCollection actors{ false };
		PromiseStream<Future<Void>> addActor;
		Future<Void> onError;
		std::unique_ptr<CrustaceanPlacement> placement;
	};

	CrustaceanResolverOffice(const ResolverInterface& interf,
	                         const InitializeResolverRequest& request,
	                         const Reference<AsyncVar<ServerDBInfo> const>& db)
	  : interf(interf), request(request), db(db) {}

	const ResolverInterface interf;
	InitializeResolverRequest request;
	const Reference<AsyncVar<ServerDBInfo> const> db;
	std::unique_ptr<Room> room;
	Optional<TxnStateRequest> arrived;
};

extern "C" {
uint64_t crustacean_resolver_office_hold(CrustaceanResolverOffice*, const uint64_t resolver[2], CrustaceanCompletion);
uint64_t crustacean_resolver_office_work(CrustaceanResolverWork*, CrustaceanCompletion);

void crustacean_resolver_office_drop(CrustaceanResolverOffice* office) {
	delete office;
}
void crustacean_resolver_office_enter(CrustaceanResolverOffice* office) {
	const InitializeResolverRequest& request = office->request;
	office->room = std::make_unique<CrustaceanResolverOffice::Room>();
	office->room->resolver = makeReference<CrustaceanResolver>(
	    office->interf.id(), request.commitProxyCount, request.resolverCount, request.encryptMode, office->db);
	office->room->actors.add(waitFailureServer(office->interf.waitFailure.getFuture()));
	office->room->actors.add(traceRole(Role::RESOLVER, office->interf.id()));
	TraceEvent("ResolverInit", office->interf.id())
	    .detail("RecoveryCount", request.recoveryCount)
	    .detail("EncryptMode", request.encryptMode.toString());
}
void crustacean_resolver_office_leave(CrustaceanResolverOffice* office) {
	office->room.reset();
}
int32_t crustacean_resolver_office_is_ready(CrustaceanResolverOffice* office) {
	return office->request.masterLifetime.isEqual(office->db->get().masterLifetime) &&
	       office->db->get().recoveryState >= RecoveryState::RECOVERY_TRANSACTION;
}
CrustaceanOperation* crustacean_resolver_office_news(CrustaceanResolverOffice* office) {
	return awaited(office->db->onChange());
}
CrustaceanOutcome crustacean_resolver_office_open(CrustaceanResolverOffice* office) {
	return attempted([&]() -> CrustaceanOperation* {
		CrustaceanResolverOffice::Room& room = *office->room;
		CrustaceanResolver& resolver = *room.resolver;
		resolver.logSystem =
		    ILogSystem::fromServerDBInfo(office->interf.id(), office->db->get(), false, room.addActor);
		resolver.localTLogCount = office->db->get().logSystemConfig.numLogs();
		room.onError =
		    transformError(actorCollection(room.addActor.getFuture()), broken_promise(), resolver_failed());
		if (!SERVER_KNOBS->PROXY_USE_RESOLVER_PRIVATE_MUTATIONS) {
			return nullptr;
		}
		resolver.logAdapter =
		    new LogSystemDiskQueueAdapter(resolver.logSystem, Reference<AsyncVar<PeekTxsInfo>>(), 1, false);
		resolver.txnStateStore = keyValueStoreLogSystem(resolver.logAdapter,
		                                                office->db,
		                                                office->interf.id(),
		                                                2e9,
		                                                true,
		                                                true,
		                                                true,
		                                                resolver.encryptMode.isEncryptionEnabled());
		room.placement.reset(
		    new CrustaceanPlacement{ resolver.keyInfo, &resolver.storageCache, resolver.txnStateStore });
		return awaited(success(resolver.txnStateStore->readValue(StringRef())));
	});
}
void crustacean_resolver_office_chain_logs(CrustaceanResolverOffice* office) {
	if (SERVER_KNOBS->ENABLE_VERSION_VECTOR_TLOG_UNICAST) {
		office->room->resolver->chainLogs(office->db->get().logSystemConfig.numLogs());
	}
}
void crustacean_resolver_office_resolve(CrustaceanResolverOffice* office) {
	office->room->actors.add(office->room->resolver->serve(office->interf));
}
CrustaceanOperation* crustacean_resolver_office_listen(CrustaceanResolverOffice* office,
                                                       CrustaceanResolverSummons summons) {
	switch (summons) {
	case CrustaceanResolverSummons::Work:
		return awaited(office->room->actors.getResult());
	case CrustaceanResolverSummons::Failure:
		return awaited(office->room->onError);
	case CrustaceanResolverSummons::State:
		return new CrustaceanIncoming<TxnStateRequest>(office->interf.txnState.getFuture(), office->arrived);
	}
	UNREACHABLE();
}
CrustaceanOutcome crustacean_resolver_office_part(CrustaceanResolverOffice* office) {
	return attempted([&] {
		ASSERT(SERVER_KNOBS->PROXY_USE_RESOLVER_PRIVATE_MUTATIONS);
		return new CrustaceanResolverPart{ std::exchange(office->arrived, {}).get() };
	});
}
void crustacean_resolver_office_employ(CrustaceanResolverOffice* office, CrustaceanResolverWork* work) {
	office->room->addActor.send(CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_resolver_office_work(work, completion); }));
}
int32_t crustacean_resolver_office_is_removed(CrustaceanResolverOffice* office) {
	const ServerDBInfo& info = office->db->get();
	return info.recoveryCount >= office->request.recoveryCount &&
	       std::count(info.resolvers.begin(), info.resolvers.end(), office->interf) == 0;
}
void crustacean_resolver_office_report_end(CrustaceanResolverOffice* office, CrustaceanOutcome fault) {
	TraceEvent("ResolverTerminated", office->interf.id()).errorUnsuppressed(toError(fault));
}

void crustacean_resolver_part_drop(CrustaceanResolverPart* part) {
	delete part;
}
int64_t crustacean_resolver_part_sequence(const CrustaceanResolverPart* part) {
	return part->request.sequence;
}
int32_t crustacean_resolver_part_is_last(const CrustaceanResolverPart* part) {
	return part->request.last;
}
void crustacean_resolver_office_keep(CrustaceanResolverOffice* office, CrustaceanResolverPart* part) {
	IKeyValueStore* store = office->room->resolver->txnStateStore;
	for (const KeyValueRef& pair : part->request.data) {
		store->set(pair, &part->request.arena);
	}
	store->commit(true);
}
CrustaceanOperation* crustacean_resolver_office_ciphers(CrustaceanResolverOffice* office) {
	static const std::unordered_set<EncryptCipherDomainId> domains = { SYSTEM_KEYSPACE_ENCRYPT_DOMAIN_ID,
		                                                               ENCRYPT_HEADER_DOMAIN_ID };
	return office->room->resolver->encryptMode.isEncryptionEnabled()
	           ? awaited(success(GetEncryptCipherKeys<ServerDBInfo>::getLatestEncryptCipherKeys(
	                 office->db, domains, BlobCipherMetrics::TLOG)))
	           : nullptr;
}
const CrustaceanStore* crustacean_resolver_office_store(CrustaceanResolverOffice* office) {
	return static_cast<CrustaceanMemoryStore*>(office->room->resolver->txnStateStore)->handle();
}
CrustaceanPlacement* crustacean_resolver_office_placement(CrustaceanResolverOffice* office) {
	return office->room->placement.get();
}
CrustaceanResolverPage crustacean_resolver_office_page() {
	return { size_t(SERVER_KNOBS->BUGGIFIED_ROW_LIMIT), int64_t(SERVER_KNOBS->APPLY_MUTATION_BYTES) };
}
void crustacean_resolver_office_finish_restoring(CrustaceanResolverOffice* office) {
	office->room->resolver->txnStateStore->enableSnapshot();
}
void crustacean_resolver_office_pass_on(CrustaceanResolverOffice* office, CrustaceanResolverPart* part) {
	office->room->addActor.send(broadcastTxnRequest(part->request, SERVER_KNOBS->TXN_STATE_SEND_AMOUNT, true));
}
}

Future<Void> resolver(ResolverInterface const& interf,
                      InitializeResolverRequest const& request,
                      Reference<AsyncVar<ServerDBInfo> const> const& db) {
	const uint64_t id[2] = { interf.id().first(), interf.id().second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_resolver_office_hold(new CrustaceanResolverOffice(interf, request, db), id, completion);
	});
}
