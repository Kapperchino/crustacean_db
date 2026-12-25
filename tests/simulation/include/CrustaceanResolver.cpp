#include "CrustaceanResolver.h"
#include "fdbclient/GetEncryptCipherKeys.h"
#include "fdbclient/Knobs.h"
#include "fdbserver/ConflictSet.h"
#include "fdbserver/Knobs.h"
#include "flow/SimBugInjector.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

struct CrustaceanBatchOrder {
	int64_t previous, version, received;
	uint8_t host[16];
	uint16_t port, flags;
};
struct CrustaceanBatchSize {
	size_t transactions;
	int64_t bytes;
};
struct CrustaceanResolverRanges {
	const KeyRangeRef* first;
	size_t count;
};
struct CrustaceanResolverClaims {
	int64_t readVersion;
	CrustaceanResolverRanges reads, writes;
	int32_t reportsConflicts;
};
enum class CrustaceanResolverVerdict : uint32_t { Commit, TooOld, Conflict };
struct CrustaceanResolverRuling {
	CrustaceanResolverVerdict verdict;
	int32_t reportsConflicts;
	const size_t* conflicts;
	size_t count;
};
struct CrustaceanResolverRulings {
	const CrustaceanResolverRuling* first;
	size_t count;
};
enum class CrustaceanResolverStage : uint32_t { Arrived, Admitted, Ordered, Resolved };
enum class CrustaceanSabotage : uint32_t { AcceptTooOld, IgnoreReads, IgnoreWrites };

using CrustaceanStateRecord = Standalone<VectorRef<StateTransactionRef>>;

struct CrustaceanDraft {
	std::unique_ptr<ResolveTransactionBatchReply> reply = std::make_unique<ResolveTransactionBatchReply>();
	std::unique_ptr<LogPushData> toCommit;
};
struct CrustaceanDrafted {
	CrustaceanDraft* draft;
	CrustaceanStateRecord* state;
	int32_t shardsChanged;
	size_t transactions;
	int64_t bytes, mutations;
};
struct CrustaceanSplitQuestion {
	CrustaceanSpan range;
	int64_t amount;
	int32_t front;
};

static_assert(sizeof(StringRef) == 12 && sizeof(KeyRangeRef) == 24 && offsetof(KeyRangeRef, end) == 12);

namespace {

const std::vector<const char*> counterNames = { "ResolveBatchIn",
	                                            "ResolveBatchStart",
	                                            "ResolvedTransactions",
	                                            "ResolvedBytes",
	                                            "ResolvedReadConflictRanges",
	                                            "ResolvedWriteConflictRanges",
	                                            "TransactionsAccepted",
	                                            "TransactionsTooOld",
	                                            "TransactionsConflicted",
	                                            "ResolvedStateTransactions",
	                                            "ResolvedStateMutations",
	                                            "ResolvedStateBytes",
	                                            "ResolveBatchOut",
	                                            "MetricsRequests",
	                                            "SplitRequests" };

struct BatchCall final : CrustaceanRequestCall<ResolveTransactionBatchRequest> {
	BatchCall(ResolveTransactionBatchRequest&& request, CrustaceanResolver* resolver)
	  : CrustaceanRequestCall(std::move(request)), resolver(resolver),
	    span("R:resolveBatch"_loc, this->request.spanContext) {}

	void trace(const char* place) const {
		if (debugID.present()) {
			g_traceBatch.addEvent("CommitDebug", debugID.get().first(), place);
		}
	}

	CrustaceanResolver* resolver;
	Span span;
	Optional<UID> debugID;
	std::unordered_map<EncryptCipherDomainId, Reference<BlobCipherKey>> cipherKeys;
};

struct LoadCall final : CrustaceanRequestCall<ResolutionMetricsRequest> {
	LoadCall(ResolutionMetricsRequest&& request, CrustaceanResolver*) : CrustaceanRequestCall(std::move(request)) {}
};

struct SplitCall final : CrustaceanRequestCall<ResolutionSplitRequest> {
	SplitCall(ResolutionSplitRequest&& request, CrustaceanResolver*) : CrustaceanRequestCall(std::move(request)) {}
};

template <class Call>
Call& as(CrustaceanCall* call) {
	return *static_cast<Call*>(call);
}

CrustaceanResolverRanges toRanges(const VectorRef<KeyRangeRef>& ranges) {
	return { ranges.begin(), size_t(ranges.size()) };
}

Reference<Histogram> timing(StringRef name) {
	return Histogram::getHistogram("Resolver"_sr, name, Histogram::Unit::milliseconds);
}

uint8_t toCommitted(CrustaceanResolverVerdict verdict) {
	switch (verdict) {
	case CrustaceanResolverVerdict::Commit:
		return ConflictBatch::TransactionCommitted;
	case CrustaceanResolverVerdict::TooOld:
		return ConflictBatch::TransactionTooOld;
	case CrustaceanResolverVerdict::Conflict:
		return ConflictBatch::TransactionConflict;
	}
	UNREACHABLE();
}

struct PrivateMutations {
	PrivateMutations(const BatchCall& call, LogPushData* toCommit)
	  : call(call), locked(isLocked(call.resolver)), resolverData(call.resolver->dbgid,
	                                                              call.resolver->logSystem,
	                                                              call.resolver->txnStateStore,
	                                                              &call.resolver->keyInfo,
	                                                              toCommit,
	                                                              call.resolver->forceRecovery,
	                                                              call.request.version + 1,
	                                                              &call.resolver->storageCache,
	                                                              &call.resolver->tssMapping) {}

	void apply(const CommitTransactionRef& transaction) {
		CrustaceanResolver* resolver = call.resolver;
		if (!resolver->forceRecovery && (!locked || transaction.lock_aware)) {
			applyMetadataMutations(transaction.spanContext.orDefault(SpanContext()),
			                       resolverData,
			                       transaction.mutations,
			                       resolver->encryptMode.isEncryptionEnabled() ? &call.cipherKeys : nullptr,
			                       resolver->encryptMode);
		}
	}

	static bool isLocked(CrustaceanResolver* resolver) {
		auto lockedKey = resolver->txnStateStore->readValue(databaseLockedKey).get();
		return lockedKey.present() && lockedKey.get().size();
	}

	const BatchCall& call;
	const bool locked;
	ResolverData resolverData;
};

} // namespace

CrustaceanResolver::CrustaceanResolver(UID dbgid,
                                       int commitProxyCount,
                                       int resolverCount,
                                       EncryptionAtRestMode encryptMode,
                                       Reference<AsyncVar<ServerDBInfo> const> db)
  : dbgid(dbgid), db(db), encryptMode(encryptMode), cc("Resolver", dbgid.toString()),
    timings({ timing("QueueWait"_sr), timing("ComputeTime"_sr), timing("Latency"_sr) }),
    queueDepth(
        Histogram::getHistogram("Resolver"_sr, "QueueDepth"_sr, Histogram::Unit::countLinear, 0, 31)),
    resolving(crustacean_resolving_create(
        this,
        { { dbgid.first(), dbgid.second() },
          size_t(commitProxyCount),
          size_t(resolverCount),
          SERVER_KNOBS->MAX_WRITE_TRANSACTION_LIFE_VERSIONS,
          SERVER_KNOBS->RESOLVER_STATE_MEMORY_LIMIT,
          SERVER_KNOBS->COMMIT_SLEEP_TIME,
          toCrustacean(SERVER_KNOBS->PROXY_USE_RESOLVER_PRIVATE_MUTATIONS ? normalKeys.end : allKeys.end),
          SERVER_KNOBS->KEY_BYTES_PER_SAMPLE,
          size_t(CLIENT_KNOBS->SPLIT_KEY_SIZE_LIMIT),
          SERVER_KNOBS->SAMPLE_OFFSET_PER_KEY,
          SERVER_KNOBS->SAMPLE_EXPIRATION_TIME,
          SERVER_KNOBS->SAMPLE_POLL_TIME })) {
	for (const char* name : counterNames) {
		counters.push_back(std::make_unique<Counter>(name, cc));
	}
	specialCounter(cc, "Version", [this]() { return crustacean_resolving_progress(resolving).version; });
	specialCounter(cc, "NeededVersion", [this]() { return crustacean_resolving_progress(resolving).needed; });
	specialCounter(cc, "TotalStateBytes", [this]() { return crustacean_resolving_progress(resolving).stateBytes; });
	logger = cc.traceCounters("ResolverMetrics", dbgid, SERVER_KNOBS->WORKER_LOGGING_INTERVAL, "ResolverMetrics");
}

CrustaceanResolver::~CrustaceanResolver() {
	logger.cancel();
	crustacean_resolving_destroy(resolving);
}

Future<Void> CrustaceanResolver::serve(const ResolverInterface& resolver) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_resolving_serve(resolving,
		                                  toInbox<BatchCall>(resolver.resolve.getFuture(), this),
		                                  toInbox<LoadCall>(resolver.metrics.getFuture(), this),
		                                  toInbox<SplitCall>(resolver.split.getFuture(), this),
		                                  completion);
	});
}

extern "C" {

void crustacean_resolving_count(CrustaceanResolver* resolver, uint32_t metric, int64_t amount) {
	*resolver->counters[metric] += amount;
}
void crustacean_resolving_time(CrustaceanResolver* resolver, uint32_t timing, double seconds) {
	resolver->timings[timing]->sampleSeconds(seconds);
}
void crustacean_resolving_depth(CrustaceanResolver* resolver, size_t waiters) {
	resolver->queueDepth->sampleRecordCounter(waiters);
}

int32_t crustacean_resolving_is_sabotaged(CrustaceanResolver* resolver) {
	resolver->bugs = SimBugInjector().get<ResolverBug>(ResolverBugID());
	return bool(resolver->bugs);
}
int32_t crustacean_resolving_sabotage(CrustaceanResolver* resolver, CrustaceanSabotage sabotage) {
	const double probabilities[] = { resolver->bugs->ignoreTooOldProbability,
		                             resolver->bugs->ignoreReadSetProbability,
		                             resolver->bugs->ignoreWriteSetProbability };
	bool strikes = deterministicRandom()->random01() < probabilities[uint32_t(sabotage)];
	if (strikes) {
		resolver->bugs->hit();
	}
	return strikes;
}

CrustaceanBatchOrder crustacean_batch_order(CrustaceanCall* call) {
	const ResolveTransactionBatchRequest& request = as<BatchCall>(call).request;
	CrustaceanBatchOrder order{ request.prevVersion, request.version, request.lastReceivedVersion, {}, 0, 0 };
	if (request.prevVersion >= 0) {
		NetworkAddress address = request.reply.getEndpoint().getPrimaryAddress();
		if (address.isV6()) {
			std::copy_n(address.ip.toV6().begin(), sizeof(order.host), order.host);
		} else {
			uint32_t host = address.ip.toV4();
			memcpy(order.host, &host, sizeof(host));
			order.host[15] = 4;
		}
		order.port = address.port;
		order.flags = address.flags;
	}
	return order;
}
CrustaceanBatchSize crustacean_batch_size(CrustaceanCall* call) {
	const ResolveTransactionBatchRequest& request = as<BatchCall>(call).request;
	return { size_t(request.transactions.size()), int64_t(request.transactions.expectedSize()) };
}
double crustacean_batch_asked_at(CrustaceanCall* call) {
	return as<BatchCall>(call).request.requestTime();
}
CrustaceanResolverClaims crustacean_batch_transaction(CrustaceanCall* call, size_t index) {
	const CommitTransactionRef& transaction = as<BatchCall>(call).request.transactions[index];
	return { transaction.read_snapshot,
		     toRanges(transaction.read_conflict_ranges),
		     toRanges(transaction.write_conflict_ranges),
		     transaction.report_conflicting_keys };
}
CrustaceanOperation* crustacean_batch_unlock(CrustaceanCall* call) {
	static const std::unordered_set<EncryptCipherDomainId> metadataDomainIds = { SYSTEM_KEYSPACE_ENCRYPT_DOMAIN_ID,
		                                                                         ENCRYPT_HEADER_DOMAIN_ID };
	BatchCall& batch = as<BatchCall>(call);
	return batch.resolver->encryptMode.isEncryptionEnabled()
	           ? toOperation(map(GetEncryptCipherKeys<ServerDBInfo>::getLatestEncryptCipherKeys(
	                                 batch.resolver->db, metadataDomainIds, BlobCipherMetrics::TLOG),
	                             [&batch](const auto& cipherKeys) {
		                             batch.cipherKeys = cipherKeys;
		                             return Void();
	                             }))
	           : nullptr;
}
void crustacean_batch_mark(CrustaceanCall* call, CrustaceanResolverStage stage) {
	BatchCall& batch = as<BatchCall>(call);
	switch (stage) {
	case CrustaceanResolverStage::Arrived:
		if (batch.request.debugID.present()) {
			batch.debugID = nondeterministicRandom()->randomUniqueID();
			g_traceBatch.addAttach(
			    "CommitAttachID", batch.request.debugID.get().first(), batch.debugID.get().first());
		}
		batch.trace("Resolver.resolveBatch.Before");
		break;
	case CrustaceanResolverStage::Admitted:
		batch.trace("Resolver.resolveBatch.AfterQueueSizeCheck");
		break;
	case CrustaceanResolverStage::Ordered:
		batch.trace("Resolver.resolveBatch.AfterOrderer");
		break;
	case CrustaceanResolverStage::Resolved:
		batch.trace("Resolver.resolveBatch.After");
		break;
	}
}

CrustaceanDrafted crustacean_batch_draft(CrustaceanCall* call, CrustaceanResolverRulings rulings) {
	const BatchCall& batch = as<BatchCall>(call);
	const ResolveTransactionBatchRequest& request = batch.request;
	auto draft = std::make_unique<CrustaceanDraft>();
	auto state = std::make_unique<CrustaceanStateRecord>();
	ResolveTransactionBatchReply& reply = *draft->reply;
	reply.writtenTags = request.writtenTags;
	reply.debugID = request.debugID;
	reply.committed.resize(reply.arena, rulings.count);
	for (size_t t = 0; t < rulings.count; t++) {
		const CrustaceanResolverRuling& ruling = rulings.first[t];
		reply.committed[t] = toCommitted(ruling.verdict);
		if (ruling.reportsConflicts) {
			VectorRef<int>& conflicts = reply.conflictingKeyRangeMap[t];
			for (size_t read = 0; read < ruling.count; read++) {
				conflicts.push_back(reply.arena, ruling.conflicts[read]);
			}
		}
	}

	std::unique_ptr<PrivateMutations> privateMutations;
	if (SERVER_KNOBS->PROXY_USE_RESOLVER_PRIVATE_MUTATIONS) {
		draft->toCommit =
		    std::make_unique<LogPushData>(batch.resolver->logSystem, batch.resolver->localTLogCount);
		privateMutations = std::make_unique<PrivateMutations>(batch, draft->toCommit.get());
	}
	CrustaceanDrafted drafted{ nullptr, nullptr, 0, size_t(request.txnStateTransactions.size()), 0, 0 };
	for (int t : request.txnStateTransactions) {
		const CommitTransactionRef& transaction = request.transactions[t];
		bool committed = reply.committed[t] == ConflictBatch::TransactionCommitted;
		drafted.mutations += transaction.mutations.size();
		drafted.bytes += transaction.mutations.expectedSize();
		state->push_back_deep(state->arena(),
		                      StateTransactionRef(committed, transaction.mutations, transaction.tenantIds));
		if (committed && privateMutations) {
			privateMutations->apply(transaction);
		}
	}
	if (draft->toCommit) {
		for (const auto& mutations : draft->toCommit->getAllMessages()) {
			reply.privateMutations.push_back(reply.arena, mutations);
			reply.arena.dependsOn(mutations.arena());
		}
		draft->toCommit->saveTags(reply.writtenTags);
		reply.privateMutationCount = draft->toCommit->getMutationCount();
		drafted.shardsChanged = draft->toCommit->isShardChanged();
	}
	drafted.draft = draft.release();
	drafted.state = state.release();
	return drafted;
}
void crustacean_batch_send(CrustaceanCall* call, const ResolveTransactionBatchReply* reply) {
	as<BatchCall>(call).request.reply.send(*reply);
}

void crustacean_state_drop(CrustaceanStateRecord* state) {
	delete state;
}
void crustacean_draft_include(CrustaceanDraft* draft, const CrustaceanStateRecord* state) {
	draft->reply->stateMutations.push_back(draft->reply->arena, *state);
	draft->reply->arena.dependsOn(state->arena());
}
void crustacean_draft_logs(CrustaceanDraft* draft, void* context, void (*visit)(void*, uint16_t)) {
	std::set<uint16_t> logs;
	draft->toCommit->getLocations(draft->reply->writtenTags, logs);
	for (uint16_t log : logs) {
		visit(context, log);
	}
}
void crustacean_draft_link(CrustaceanDraft* draft, uint16_t log, int64_t previous) {
	draft->reply->tpcvMap[log] = previous;
}
ResolveTransactionBatchReply* crustacean_draft_finish(CrustaceanDraft* draft) {
	return draft->reply.release();
}
void crustacean_draft_drop(CrustaceanDraft* draft) {
	delete draft;
}
void crustacean_resolving_reply_drop(ResolveTransactionBatchReply* reply) {
	delete reply;
}

void crustacean_load_reply(CrustaceanCall* call, int64_t load) {
	as<LoadCall>(call).request.reply.send(ResolutionMetricsReply(load));
}
CrustaceanSplitQuestion crustacean_split_request(CrustaceanCall* call) {
	const ResolutionSplitRequest& request = as<SplitCall>(call).request;
	return { { toCrustacean(request.range.begin), toCrustacean(request.range.end) }, request.offset, request.front };
}
void crustacean_split_reply(CrustaceanCall* call, CrustaceanKey key, int64_t used) {
	ResolutionSplitReply reply;
	reply.key = toRef(key);
	reply.used = used;
	as<SplitCall>(call).request.reply.send(reply);
}
}
