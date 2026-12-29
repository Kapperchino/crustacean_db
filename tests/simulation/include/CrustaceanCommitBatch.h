#pragma once
#include "CrustaceanCommitProxy.h"
#include "CrustaceanFlow.h"

struct CrustaceanCommitBatch;

enum class CrustaceanBatchPhase : uint32_t { Queueing, Resolution, Processing, Logging, Replies };
enum class CrustaceanBatchMeasure : uint32_t {
	Queueing,
	CommitVersion,
	Resolution,
	PostResolution,
	Processing,
	Logging,
	Replies
};
enum class CrustaceanBatchQueue : uint32_t { Versions, Logs };
enum class CrustaceanBatchRestart : uint32_t { AwaitCommit, ProxyShutdown };
enum class CrustaceanBatchRefusal : uint32_t { TooOld, Conflict };

struct CrustaceanResetRule {
	int64_t mostBatches;
	double pause;
};
struct CrustaceanQueueRule {
	CrustaceanResetRule reset;
	double longestWait;
	int32_t mayRefuse;
};
struct CrustaceanBatchDomains {
	const int64_t* first;
	size_t count;
};
struct CrustaceanBatchPlace {
	size_t version, transaction;
};
struct CrustaceanBatchVerdict {
	CrustaceanOutcome outcome;
	int32_t isSet;
};
struct CrustaceanPicked {
	int32_t kind, isSealed, isSystem;
	int64_t bytes;
};
struct CrustaceanBatchWritten {
	int64_t mutations, bytes;
};
struct CrustaceanBatchPace {
	int64_t operations;
	double estimate, spent, longestUnreported;
};
struct CrustaceanDomainVisitor {
	void* context;
	void (*visit)(void* context, int64_t domain);
};

extern "C" uint64_t crustacean_commit_batch_commit(CrustaceanCommitBatch*, const uint64_t proxy[2], CrustaceanCompletion);

using ProxyState = CrustaceanProxyCommitData;

static CrustaceanRegistry& registry(ProxyCommitData* proxy) {
	return crustacean(proxy).registry;
}
static const CrustaceanProxy* portedProxy(ProxyCommitData* proxy) {
	return crustacean(proxy).front->proxy.get();
}
static CrustaceanPipeline* pipeline(ProxyCommitData* proxy) {
	return crustacean(proxy).pipeline.get();
}

struct CrustaceanResolution {
	ProxyCommitData* proxy;
	std::vector<ResolveTransactionBatchRequest> requests;
	CrustaceanDispatchHandle dispatch;

	CrustaceanResolution(ProxyCommitData* proxy, Version version, Version previous, const Span& parent)
	  : proxy(proxy), requests(proxy->resolvers.size()),
	    dispatch(crustacean_dispatch_create(crustacean(proxy).resolverMap.get())) {
		for (auto& request : requests) {
			request.spanContext = parent.context;
			request.prevVersion = previous;
			request.version = version;
			request.lastReceivedVersion = proxy->version.get();
		}
	}

	void addTransaction(CommitTransactionRequest& request, Version version, int position) {
		CommitTransactionRef& transaction = request.transaction;
		ASSERT(position >= 0 && position < 32768);
		for (MutationRef& mutation : transaction.mutations) {
			DEBUG_MUTATION("AddTr", version, mutation, proxy->dbgid).detail("Idx", position);
			if (mutation.type == MutationRef::SetVersionstampedKey) {
				crustaceanStamp(mutation, &MutationRef::param1, version, position);
				transaction.write_conflict_ranges.push_back(requests[0].arena,
				                                            singleKeyRange(mutation.param1, requests[0].arena));
			} else if (mutation.type == MutationRef::SetVersionstampedValue) {
				crustaceanStamp(mutation, &MutationRef::param2, version, position);
			}
		}
		const bool changesState =
		    std::any_of(transaction.mutations.begin(), transaction.mutations.end(), isMetadataMutation);
		if (changesState && !request.isLockAware()) {
			transaction.read_conflict_ranges.push_back(request.arena,
			                                           KeyRangeRef(databaseLockedKey, databaseLockedKeyEnd));
		}
		const auto send = changesState ? crustacean_dispatch_add_metadata : crustacean_dispatch_add;
		crustaceanThrow(send(dispatch.get(),
		                     crustacean(proxy).resolverMap.get(),
		                     { transaction.read_snapshot,
		                       toCrustacean(transaction.read_conflict_ranges),
		                       toCrustacean(transaction.write_conflict_ranges) }));
	}

	void addMetadata(ResolveTransactionBatchRequest& request, CommitTransactionRef& out, CommitTransactionRequest& in) {
		const bool tenantRequired = proxy->getTenantMode() == TenantMode::REQUIRED;
		VectorRef<int64_t> tenants;
		for (const MutationRef& mutation : in.transaction.mutations) {
			if (isMetadataMutation(mutation)) {
				out.mutations.push_back(request.arena, mutation);
			} else if (tenantRequired && !in.tenantInfo.hasTenant() && !isSystemKey(mutation.param1) &&
			           isSingleKeyMutation((MutationRef::Type)mutation.type)) {
				tenants.push_back(request.arena, TenantAPI::extractTenantIdFromMutation(mutation));
			}
		}
		out.lock_aware = in.isLockAware();
		out.spanContext = in.spanContext;
		if (tenantRequired) {
			out.tenantIds = tenants;
		}
	}

	void addHandout(int resolver, CommitTransactionRequest& in, CrustaceanHandout handout) {
		const CommitTransactionRef& transaction = in.transaction;
		ResolveTransactionBatchRequest& request = requests[resolver];
		const int position = request.transactions.size();
		request.transactions.resize(request.arena, position + 1);
		CommitTransactionRef& out = request.transactions.back();
		out.read_snapshot = transaction.read_snapshot;
		out.report_conflicting_keys = transaction.report_conflicting_keys;
		out.read_conflict_ranges.reserve(request.arena, handout.reads.count);
		out.write_conflict_ranges.reserve(request.arena, handout.writes.count);
		std::for_each_n(handout.reads.first, handout.reads.count, [&](uint32_t read) {
			out.read_conflict_ranges.push_back(request.arena, transaction.read_conflict_ranges[read]);
		});
		std::for_each_n(handout.writes.first, handout.writes.count, [&](uint32_t write) {
			out.write_conflict_ranges.push_back(request.arena, transaction.write_conflict_ranges[write]);
		});
		if (std::any_of(transaction.mutations.begin(), transaction.mutations.end(), isMetadataMutation)) {
			request.txnStateTransactions.push_back(request.arena, position);
			if (resolver == 0) {
				addMetadata(request, out, in);
			}
		}
	}

	void addHandouts(int resolver, std::vector<CommitTransactionRequest>& transactions) {
		struct Destination {
			CrustaceanResolution* resolution;
			int resolver;
			std::vector<CommitTransactionRequest>& transactions;
		};
		Destination destination{ this, resolver, transactions };
		crustacean_dispatch_handouts(
		    dispatch.get(), resolver, { &destination, [](void* context, CrustaceanHandout handout) {
			                               Destination& to = *static_cast<Destination*>(context);
			                               to.resolution->addHandout(
			                                   to.resolver, to.transactions[handout.transaction], handout);
		                               } });
	}
};

struct CrustaceanCommitBatch : NonCopyable {
	using StoreCommit = std::pair<Future<LogSystemDiskQueueAdapter::CommitMessage>, Future<Void>>;
	using Ciphers = std::unordered_map<EncryptCipherDomainId, Reference<BlobCipherKey>>;

	struct Current {
		MutationRef mutation, written;
		Optional<MutationRef> sealed;
		Arena arena;
	};

	CrustaceanCommitBatch(ProxyCommitData* proxy, std::vector<CommitTransactionRequest>&& transactions, int memoryBytes)
	  : proxy(proxy), transactions(std::move(transactions)), memoryBytes(memoryBytes), startTime(now()),
	    number(++proxy->localCommitBatchesStarted), toCommit(proxy->logSystem, proxy->localTLogCount),
	    span("MP:commitBatch"_loc), committed(this->transactions.size()) {
		crustacean_pipeline_enter(pipeline(proxy), number);
		for (const auto& request : this->transactions) {
			operations += request.transaction.mutations.size();
			bytes += request.transaction.mutations.expectedSize();
		}
		if (operations != 0) {
			latencyBucket = std::min<int>(
			    SERVER_KNOBS->PROXY_COMPUTE_BUCKETS - 1,
			    SERVER_KNOBS->PROXY_COMPUTE_BUCKETS * bytes /
			        (operations * (CLIENT_KNOBS->VALUE_SIZE_LIMIT + CLIENT_KNOBS->KEY_SIZE_LIMIT)));
		}
		ASSERT(SERVER_KNOBS->MAX_READ_TRANSACTION_LIFE_VERSIONS <= SERVER_KNOBS->MAX_VERSIONS_IN_FLIGHT);
	}

	NotifiedVersion& queue(CrustaceanBatchQueue queue) const {
		return queue == CrustaceanBatchQueue::Versions ? proxy->latestLocalCommitBatchResolving
		                                               : proxy->latestLocalCommitBatchLogging;
	}
	double releaseEstimate() const { return crustacean_pipeline_delay(pipeline(proxy), latencyBucket, operations); }
	bool isCrowded() const { return crustacean_pipeline_is_crowded(pipeline(proxy), number); }
	void advanceCommitted(Version version) const {
		crustacean_pipeline_observe_commit(pipeline(proxy), version);
		proxy->committedVersion.set(version);
	}
	void releaseLogs() const { proxy->latestLocalCommitBatchLogging.set(number); }
	void markChecksum(MutationRef& mutation) const {
		if (CLIENT_KNOBS->ENABLE_ACCUMULATIVE_CHECKSUM) {
			mutation.setAccumulativeChecksumIndex(getCommitProxyAccumulativeChecksumIndex(proxy->commitProxyIndex));
		}
	}
	bool isEncrypting() const { return proxy->encryptMode.isEncryptionEnabled(); }
	EncryptCipherDomainId domainOf(const MutationRef& mutation) const {
		return registry(proxy).domain(mutation,
		                              proxy->encryptMode.mode == EncryptionAtRestMode::CLUSTER_AWARE
		                                  ? CrustaceanKeyring::Shared
		                                  : CrustaceanKeyring::PerTenant);
	}
	Optional<Value> stored(KeyRef key) const { return proxy->txnStateStore->readValue(key).get(); }
	void keepStoreCommit() {
		auto message = proxy->logAdapter->getCommitMessage();
		storeCommits.emplace_back(message, proxy->txnStateStore->commit());
	}
	void acknowledgeStore() const {
		for (const auto& [message, durable] : storeCommits) {
			ASSERT(!durable.isReady());
			message.get().acknowledge.send(Void());
			ASSERT(durable.isReady());
		}
	}
	const StateTransactionRef& foreign(size_t resolver, CrustaceanBatchPlace place) const {
		return resolution[resolver].stateMutations[place.version][place.transaction];
	}
	void recordBackup(const std::vector<KeyRef>& destinations, const MutationRef& mutation) {
		for (KeyRef destination : destinations) {
			backups[destination].push_back_deep(backupArena, mutation);
		}
	}
	bool isRecentVersion() const {
		return prevVersion && commitVersion - prevVersion < SERVER_KNOBS->MAX_VERSIONS_IN_FLIGHT / 2;
	}

	ProxyCommitData* const proxy;
	std::vector<CommitTransactionRequest> transactions;
	const int memoryBytes;
	const double startTime;
	const int64_t number;
	LogPushData toCommit;
	Span span;
	std::unique_ptr<Span> phase, waiting;
	Optional<UID> debugID;
	int operations = 0;
	int64_t bytes = 0;
	int latencyBucket = 0;
	std::vector<uint8_t> committed;

	GetCommitVersionReply versionReply;
	GetRawCommittedVersionReply liveVersion;
	Version commitVersion, prevVersion;
	Future<Void> releaseDelay, released;

	int64_t maxTransactionBytes = 0;
	CrustaceanDispatchHandle dispatch;
	std::vector<Future<ResolveTransactionBatchReply>> replies;
	std::vector<ResolveTransactionBatchReply> resolution;
	Future<Ciphers> cipherRequest;
	Ciphers ciphers;

	Arena arena;
	Optional<Value> previousCoordinators, metadataVersionAfter;
	std::vector<StoreCommit> storeCommits;
	std::unordered_set<int64_t> writers;
	bool locked = false, lockedAfter = false;

	Current current;
	std::map<Key, MutationListRef> backups;
	Arena backupArena;
	std::map<Key, MutationListRef>::const_iterator backup;
	MutationListRef::Blob* backupBlock = nullptr;
	BinaryWriter backupWriter{ Unversioned() };
	IdempotencyIdKVBuilder idempotencyIds;

	LogSystemDiskQueueAdapter::CommitMessage stateMessages;
	Future<Version> logged;
	double commitStartTime;
	std::unordered_map<uint16_t, Version> tpcvMap;
	std::set<Tag> writtenTags, writtenTagsPreResolution;
};

extern "C" {
void crustacean_commit_batch_drop(CrustaceanCommitBatch* batch) {
	delete batch;
}
size_t crustacean_commit_batch_size(CrustaceanCommitBatch* batch) {
	return batch->transactions.size();
}
int32_t crustacean_commit_batch_encryption(CrustaceanCommitBatch* batch) {
	return batch->proxy->encryptMode.mode;
}
int64_t crustacean_commit_batch_tenant(CrustaceanCommitBatch* batch, size_t transaction) {
	return batch->transactions[transaction].tenantInfo.tenantId;
}
void crustacean_commit_batch_begin(CrustaceanCommitBatch* batch, CrustaceanBatchPhase phase) {
	const Location location = phase == CrustaceanBatchPhase::Queueing     ? "MP:preresolutionProcessing"_loc
	                          : phase == CrustaceanBatchPhase::Resolution ? "MP:getResolution"_loc
	                          : phase == CrustaceanBatchPhase::Processing ? "MP:postResolution"_loc
	                          : phase == CrustaceanBatchPhase::Logging    ? "MP:transactionLogging"_loc
	                                                                      : "MP:reply"_loc;
	batch->phase = std::make_unique<Span>(location, batch->span.context);
}
void crustacean_commit_batch_end(CrustaceanCommitBatch* batch) {
	batch->waiting.reset();
	batch->phase.reset();
}
void crustacean_commit_batch_mark(CrustaceanCommitBatch* batch, uint32_t milestone) {
	static constexpr const char* places[] = {
		"CommitProxyServer.commitBatch.GettingCommitVersion",
		"CommitProxyServer.commitBatch.GotCommitVersion",
		"CommitProxyServer.commitBatch.AfterResolution",
		"CommitProxyServer.commitBatch.ProcessingMutations",
		"CommitProxyServer.commitBatch.ApplyMetadataEffect",
		"CommitProxyServer.commitBatch.DetermineCommittedTransactions",
		"CommitProxyServer.commitBatch.ApplyMetadataToCommittedTxn",
		"CommitProxyServer.commitBatch.AssignMutationToSS",
		"CommitProxyServer.commitBatch.AfterStoreCommits",
		"CommitProxyServer.commitBatch.AfterLogPush",
		"CommitProxyServer.commitBatch.AfterReportRawCommittedVersion",
	};
	if (batch->debugID.present()) {
		g_traceBatch.addEvent("CommitDebug", batch->debugID.get().first(), places[milestone]);
	}
}
void crustacean_commit_batch_measure(CrustaceanCommitBatch* batch, CrustaceanBatchMeasure measure, double seconds) {
	ProxyStats& stats = batch->proxy->stats;
	switch (measure) {
	case CrustaceanBatchMeasure::Queueing:
		stats.computeLatency.addMeasurement(seconds);
		stats.commitBatchQueuingDist->sampleSeconds(seconds);
		break;
	case CrustaceanBatchMeasure::CommitVersion:
		stats.getCommitVersionDist->sampleSeconds(seconds);
		break;
	case CrustaceanBatchMeasure::Resolution:
		stats.resolutionDist->sampleSeconds(seconds);
		break;
	case CrustaceanBatchMeasure::PostResolution:
		stats.postResolutionDist->sampleSeconds(seconds);
		break;
	case CrustaceanBatchMeasure::Processing:
		stats.processingMutationDist->sampleSeconds(seconds);
		break;
	case CrustaceanBatchMeasure::Logging:
		stats.tlogLoggingDist->sampleSeconds(seconds);
		break;
	case CrustaceanBatchMeasure::Replies:
		stats.replyCommitDist->sampleSeconds(seconds);
		break;
	}
}
int64_t crustacean_commit_batch_behind(CrustaceanCommitBatch* batch, CrustaceanBatchQueue queue) {
	return batch->number - batch->queue(queue).get();
}
CrustaceanOperation* crustacean_commit_batch_turn(CrustaceanCommitBatch* batch, CrustaceanBatchQueue queue) {
	return awaited(batch->queue(queue).whenAtLeast(batch->number - 1));
}
void crustacean_commit_batch_release_memory(CrustaceanCommitBatch* batch) {
	batch->proxy->commitBatchesMemBytesCount -= batch->memoryBytes;
	ASSERT_ABORT(batch->proxy->commitBatchesMemBytesCount >= 0);
}
void crustacean_commit_batch_open(CrustaceanCommitBatch* batch) {
	batch->proxy->lastVersionTime = batch->startTime;
	++batch->proxy->stats.commitBatchIn;
	for (const auto& request : batch->transactions) {
		if (request.debugID.present()) {
			if (!batch->debugID.present()) {
				batch->debugID = nondeterministicRandom()->randomUniqueID();
			}
			g_traceBatch.addAttach("CommitAttachID", request.debugID.get().first(), batch->debugID.get().first());
		}
		batch->span.addLink(request.spanContext);
	}
	if (batch->debugID.present()) {
		g_traceBatch.addEvent(
		    "CommitDebug", batch->debugID.get().first(), "CommitProxyServer.commitBatch.Before");
	}
}

CrustaceanQueueRule crustacean_commit_batch_queue_rule(CrustaceanCommitBatch*) {
	return { { SERVER_KNOBS->RESET_MASTER_BATCHES, SERVER_KNOBS->RESET_MASTER_DELAY },
		     (double)SERVER_KNOBS->MAX_READ_TRANSACTION_LIFE_VERSIONS / SERVER_KNOBS->VERSIONS_PER_SECOND,
		     SERVER_KNOBS->PROXY_REJECT_BATCH_QUEUED_TOO_LONG };
}
double crustacean_commit_batch_last_master_reset(CrustaceanCommitBatch* batch) {
	return batch->proxy->lastMasterReset;
}
void crustacean_commit_batch_reset_master(CrustaceanCommitBatch* batch) {
	ProxyCommitData* proxy = batch->proxy;
	TraceEvent(SevWarnAlways, "ResetMasterNetwork", proxy->dbgid)
	    .detail("CurrentBatch", batch->number)
	    .detail("InProcessBatch", proxy->latestLocalCommitBatchResolving.get());
	FlowTransport::transport().resetConnection(proxy->master.address());
	proxy->lastMasterReset = now();
}
int32_t crustacean_commit_batch_lead(CrustaceanCommitBatch* batch, size_t transaction) {
	const CommitTransactionRequest& request = batch->transactions[transaction];
	const auto& mutations = request.transaction.mutations;
	return mutations.empty()                                     ? 0
	       : request.tenantInfo.hasTenant()                      ? 4
	       : mutations[0].param1.startsWith("\xff"_sr)           ? 1
	       : request.transaction.read_conflict_ranges.empty() ? 2
	                                                             : 3;
}
void crustacean_commit_batch_refuse(CrustaceanCommitBatch* batch, double waited) {
	TraceEvent(g_network->isSimulated() ? SevInfo : SevWarnAlways, "ProxyReject", batch->proxy->dbgid)
	    .suppressFor(0.1)
	    .detail("QDelay", waited)
	    .detail("Transactions", batch->transactions.size())
	    .detail("BatchNumber", batch->number);
	crustacean_pipeline_refuse(pipeline(batch->proxy), batch->number);
	batch->proxy->latestLocalCommitBatchResolving.set(batch->number);
}
void crustacean_commit_batch_answer_refused(CrustaceanCommitBatch* batch) {
	ProxyStats& stats = batch->proxy->stats;
	crustacean_pipeline_skip_logging(pipeline(batch->proxy), batch->number);
	batch->releaseLogs();
	for (const auto& request : batch->transactions) {
		request.reply.sendError(transaction_too_old());
	}
	++stats.commitBatchOut;
	stats.txnCommitOut += batch->transactions.size();
	stats.txnRejectedForQueuedTooLong += batch->transactions.size();
}
void crustacean_commit_batch_time_release(CrustaceanCommitBatch* batch) {
	batch->releaseDelay = delay(batch->releaseEstimate(), TaskPriority::ProxyMasterVersionReply);
}
CrustaceanOperation* crustacean_commit_batch_ask_version(CrustaceanCommitBatch* batch) {
	ProxyCommitData* proxy = batch->proxy;
	if (SERVER_KNOBS->ENABLE_VERSION_VECTOR_TLOG_UNICAST) {
		for (const auto& request : batch->transactions) {
			for (const MutationRef& mutation : request.transaction.mutations) {
				const std::vector<Tag> audience = registry(proxy).audience(mutation);
				batch->writtenTagsPreResolution.insert(audience.begin(), audience.end());
			}
		}
	}
	const GetCommitVersionRequest request(batch->phase->context,
	                                      proxy->commitVersionRequestNumber++,
	                                      proxy->mostRecentProcessedRequestNumber,
	                                      proxy->dbgid);
	return awaited(store(
	    batch->versionReply,
	    brokenPromiseToNever(proxy->master.getCommitVersion.getReply(request, TaskPriority::ProxyMasterVersionReply))));
}
void crustacean_commit_batch_adopt_version(CrustaceanCommitBatch* batch) {
	ProxyCommitData* proxy = batch->proxy;
	const GetCommitVersionReply& reply = batch->versionReply;
	proxy->mostRecentProcessedRequestNumber = reply.requestNum;
	proxy->stats.txnCommitVersionAssigned += batch->transactions.size();
	proxy->stats.lastCommitVersionAssigned = reply.version;
	batch->commitVersion = reply.version;
	crustacean_pipeline_assign(pipeline(proxy), batch->number, reply.version);
	batch->prevVersion = reply.prevVersion;
	for (const auto& change : reply.resolverChanges) {
		crustacean_resolvers_reassign(crustacean(proxy).resolverMap.get(),
		                              toCrustacean(change.range),
		                              reply.resolverChangesVersion,
		                              change.dest);
	}
}

CrustaceanResetRule crustacean_commit_batch_resolver_reset_rule(CrustaceanCommitBatch*) {
	return { SERVER_KNOBS->RESET_RESOLVER_BATCHES, SERVER_KNOBS->RESET_RESOLVER_DELAY };
}
double crustacean_commit_batch_last_resolver_reset(CrustaceanCommitBatch* batch) {
	return batch->proxy->lastResolverReset;
}
void crustacean_commit_batch_reset_resolvers(CrustaceanCommitBatch* batch) {
	ProxyCommitData* proxy = batch->proxy;
	for (const ResolverInterface& resolver : proxy->resolvers) {
		TraceEvent(SevWarnAlways, "ResetResolverNetwork", proxy->dbgid)
		    .detail("PeerAddr", resolver.address())
		    .detail("PeerAddress", resolver.address())
		    .detail("CurrentBatch", batch->number)
		    .detail("InProcessBatch", proxy->latestLocalCommitBatchLogging.get());
		FlowTransport::transport().resetConnection(resolver.address());
	}
	proxy->lastResolverReset = now();
}
CrustaceanOutcome crustacean_commit_batch_ask_resolvers(CrustaceanCommitBatch* batch) {
	return attempted([&] {
		ProxyCommitData* proxy = batch->proxy;
		CrustaceanResolution resolution(proxy, batch->commitVersion, batch->prevVersion, *batch->phase);
		std::vector<ResolveTransactionBatchRequest>& requests = resolution.requests;
		int conflictRanges = 0;
		for (int position = 0; position < batch->transactions.size(); position++) {
			CommitTransactionRequest& request = batch->transactions[position];
			resolution.addTransaction(request, batch->commitVersion, position);
			conflictRanges += request.transaction.read_conflict_ranges.size() +
			                  request.transaction.write_conflict_ranges.size();
			batch->maxTransactionBytes =
			    std::max<int64_t>(batch->maxTransactionBytes, request.transaction.expectedSize());
		}
		proxy->stats.conflictRanges += conflictRanges;
		for (int resolver = 0; resolver < requests.size(); resolver++) {
			resolution.addHandouts(resolver, batch->transactions);
		}
		for (const auto& request : requests) {
			ASSERT(request.txnStateTransactions.size() == requests[0].txnStateTransactions.size());
		}
		proxy->stats.txnCommitResolving += batch->transactions.size();
		for (int resolver = 0; resolver < requests.size(); resolver++) {
			requests[resolver].debugID = batch->debugID;
			requests[resolver].writtenTags = batch->writtenTagsPreResolution;
			batch->replies.push_back(
			    map(brokenPromiseToNever(proxy->resolvers[resolver].resolve.getReply(
			            requests[resolver], TaskPriority::ProxyResolverReply)),
			        [asked = now(), timings = proxy->stats.resolverDist[resolver]](const auto& reply) {
				        timings->sampleSeconds(now() - asked);
				        return reply;
			        }));
		}
		batch->dispatch = std::move(resolution.dispatch);
	});
}
int32_t crustacean_commit_batch_has_authenticated_headers(CrustaceanCommitBatch*) {
	return FLOW_KNOBS->ENCRYPT_HEADER_AUTH_TOKEN_ENABLED;
}
void crustacean_commit_batch_ask_ciphers(CrustaceanCommitBatch* batch, CrustaceanBatchDomains domains) {
	const std::unordered_set<EncryptCipherDomainId> wanted(domains.first, domains.first + domains.count);
	batch->cipherRequest = GetEncryptCipherKeys<ServerDBInfo>::getLatestEncryptCipherKeys(
	    batch->proxy->db, wanted, BlobCipherMetrics::TLOG);
}
void crustacean_commit_batch_release_versions_later(CrustaceanCommitBatch* batch) {
	batch->released = map(batch->releaseDelay, [proxy = batch->proxy, number = batch->number](const Void&) {
		crustacean_pipeline_release_versions(pipeline(proxy), number);
		proxy->latestLocalCommitBatchResolving.set(number);
		return Void();
	});
}
CrustaceanOperation* crustacean_commit_batch_rulings(CrustaceanCommitBatch* batch) {
	return awaited(store(batch->resolution, getAll(std::exchange(batch->replies, {}))));
}
CrustaceanOperation* crustacean_commit_batch_ciphers(CrustaceanCommitBatch* batch) {
	return awaited(store(batch->ciphers, batch->cipherRequest));
}

size_t crustacean_commit_batch_resolvers(CrustaceanCommitBatch* batch) {
	return batch->resolution.size();
}
size_t crustacean_commit_batch_versions(CrustaceanCommitBatch* batch, size_t resolver) {
	return batch->resolution[resolver].stateMutations.size();
}
size_t crustacean_commit_batch_transactions_at(CrustaceanCommitBatch* batch, size_t resolver, size_t version) {
	return batch->resolution[resolver].stateMutations[version].size();
}
int32_t crustacean_commit_batch_is_committed_by(CrustaceanCommitBatch* batch, size_t resolver, CrustaceanBatchPlace place) {
	return batch->foreign(resolver, place).committed;
}
int32_t crustacean_commit_batch_is_foreign_filled(CrustaceanCommitBatch* batch, CrustaceanBatchPlace place) {
	return !batch->foreign(0, place).mutations.empty();
}
int32_t crustacean_commit_batch_requires_tenants(CrustaceanCommitBatch* batch) {
	return batch->proxy->getTenantMode() == TenantMode::REQUIRED;
}
CrustaceanBatchVerdict crustacean_commit_batch_check_foreign_tenants(CrustaceanCommitBatch* batch, CrustaceanBatchPlace place) {
	CrustaceanBatchVerdict verdict{ {}, 0 };
	verdict.outcome = attempted([&] {
		const StateTransactionRef& foreign = batch->foreign(0, place);
		ASSERT(foreign.tenantIds.present());
		verdict.isSet = registry(batch->proxy).admits(foreign.tenantIds.get(), foreign.mutations);
		if (batch->debugID.present()) {
			TraceEvent(SevDebug, "TenantAccessCheck_ApplyMetadataEffect", batch->debugID.get())
			    .detail("TenantIds", foreign.tenantIds)
			    .detail("Mutations", foreign.mutations);
		}
	});
	return verdict;
}
CrustaceanBatchVerdict crustacean_commit_batch_apply_foreign(CrustaceanCommitBatch* batch, CrustaceanBatchPlace place) {
	bool forced = false;
	const CrustaceanOutcome outcome = attempted([&] {
		applyMetadataMutations(SpanContext(),
		                       *batch->proxy,
		                       batch->arena,
		                       batch->proxy->logSystem,
		                       batch->foreign(0, place).mutations,
		                       nullptr,
		                       nullptr,
		                       EncryptionAtRestMode::DISABLED,
		                       forced,
		                       batch->commitVersion,
		                       0,
		                       false,
		                       batch->proxy->provisional);
	});
	return { outcome, forced };
}
void crustacean_commit_batch_keep_store_commit(CrustaceanCommitBatch* batch) {
	batch->keepStoreCommit();
}
CrustaceanOutcome crustacean_commit_batch_restart_store(CrustaceanCommitBatch* batch) {
	return attempted([&] {
		batch->proxy->txnStateStore->resyncLog();
		batch->acknowledgeStore();
		batch->storeCommits.clear();
	});
}
CrustaceanBatchVerdict crustacean_commit_batch_combine_rulings(CrustaceanCommitBatch* batch) {
	const CrustaceanOutcome outcome = attempted([&] {
		std::vector<CrustaceanKey> rulings;
		for (const auto& reply : batch->resolution) {
			rulings.push_back({ reply.committed.begin(), size_t(reply.committed.size()) });
		}
		crustacean_dispatch_combine(
		    batch->dispatch.get(), { rulings.data(), rulings.size() }, batch->committed.data());
		batch->proxy->logAdapter->setNextVersion(batch->commitVersion);
		const Optional<Value> lock = batch->stored(databaseLockedKey);
		batch->locked = lock.present() && lock.get().size();
	});
	return { outcome, batch->locked };
}
int32_t crustacean_commit_batch_requires_system_keys(CrustaceanCommitBatch* batch) {
	const Optional<Value> required = batch->stored(mustContainSystemMutationsKey);
	return required.present() && required.get().size();
}
int32_t crustacean_commit_batch_reaches_system_keys(CrustaceanCommitBatch* batch, size_t transaction) {
	const auto& mutations = batch->transactions[transaction].transaction.mutations;
	return std::any_of(mutations.begin(), mutations.end(), [](const MutationRef& mutation) {
		return (mutation.type == MutationRef::ClearRange ? mutation.param2 : mutation.param1) >=
		       nonMetadataSystemKeys.end;
	});
}
uint8_t crustacean_commit_batch_ruling(CrustaceanCommitBatch* batch, size_t transaction) {
	return batch->committed[transaction];
}
void crustacean_commit_batch_overrule(CrustaceanCommitBatch* batch, size_t transaction, uint8_t ruling) {
	batch->committed[transaction] = ruling;
}
int32_t crustacean_commit_batch_is_lock_aware(CrustaceanCommitBatch* batch, size_t transaction) {
	return batch->transactions[transaction].isLockAware();
}
int32_t crustacean_commit_batch_standing(CrustaceanCommitBatch* batch, int64_t tenant) {
	const CrustaceanRegistry& tenants = registry(batch->proxy);
	return !tenants.hasTenant(tenant) ? 0 : tenants.isRestricted(tenant) ? 1 : 2;
}
void crustacean_commit_batch_report_unknown(CrustaceanCommitBatch* batch, int64_t tenant) {
	TraceEvent(SevWarn, "CommitProxyTenantNotFound", batch->proxy->dbgid)
	    .detail("Tenant", tenant)
	    .detail("Context", "Commit");
}
void crustacean_commit_batch_note_writer(CrustaceanCommitBatch* batch, int64_t tenant) {
	batch->writers.insert(tenant);
}
CrustaceanOutcome crustacean_commit_batch_split_raw_access(CrustaceanCommitBatch* batch, size_t transaction) {
	return attempted([&] {
		CommitTransactionRequest& request = batch->transactions[transaction];
		const CrustaceanAccess access = registry(batch->proxy)
		                                    .splitRawAccess(request.arena, request.transaction.mutations, batch->writers);
		if (access != CrustaceanAccess::Allowed) {
			TraceEvent(SevWarn, "IllegalTenantAccess", batch->proxy->dbgid)
			    .suppressFor(10.0)
			    .detail("Reason",
			            access == CrustaceanAccess::UnknownOwner
			                ? "Raw write to unknown tenant"
			                : "Tenant change and normal key write in same transaction");
			throw illegal_tenant_access();
		}
	});
}
void crustacean_commit_batch_refuse_access(CrustaceanCommitBatch* batch, size_t transaction, CrustaceanOutcome fault) {
	batch->transactions[transaction].reply.sendError(toError(fault));
}
CrustaceanBatchVerdict crustacean_commit_batch_apply_own(CrustaceanCommitBatch* batch, size_t transaction) {
	bool forced = false;
	const CrustaceanOutcome outcome = attempted([&] {
		const CommitTransactionRequest& request = batch->transactions[transaction];
		applyMetadataMutations(request.spanContext,
		                       *batch->proxy,
		                       batch->arena,
		                       batch->proxy->logSystem,
		                       request.transaction.mutations,
		                       SERVER_KNOBS->PROXY_USE_RESOLVER_PRIVATE_MUTATIONS ? nullptr : &batch->toCommit,
		                       &batch->ciphers,
		                       batch->proxy->encryptMode,
		                       forced,
		                       batch->commitVersion,
		                       batch->commitVersion + 1,
		                       false,
		                       batch->proxy->provisional);
	});
	return { outcome, forced };
}
void crustacean_commit_batch_report_restart(CrustaceanCommitBatch* batch, CrustaceanBatchRestart stage) {
	TraceEvent(SevWarn, "RestartingTxnSubsystem", batch->proxy->dbgid)
	    .detail("Stage", stage == CrustaceanBatchRestart::AwaitCommit ? "AwaitCommit" : "ProxyShutdown");
}
void crustacean_commit_batch_adopt_private_mutations(CrustaceanCommitBatch* batch) {
	if (SERVER_KNOBS->PROXY_USE_RESOLVER_PRIVATE_MUTATIONS) {
		ResolveTransactionBatchReply& reply = batch->resolution[0];
		batch->toCommit.setMutations(reply.privateMutationCount, reply.privateMutations);
		if (SERVER_KNOBS->ENABLE_VERSION_VECTOR_TLOG_UNICAST) {
			batch->tpcvMap = reply.tpcvMap;
		}
		batch->toCommit.addWrittenTags(reply.writtenTags);
	}
}
CrustaceanOutcome crustacean_commit_batch_finish_effects(CrustaceanCommitBatch* batch) {
	return attempted([&] {
		ProxyCommitData* proxy = batch->proxy;
		const Optional<Value> lock = batch->stored(databaseLockedKey);
		batch->lockedAfter = lock.present() && lock.get().size();
		batch->metadataVersionAfter = batch->stored(metadataVersionKey);
		batch->keepStoreCommit();
		proxy->version.set(batch->commitVersion);
		if (!proxy->validState.isSet()) {
			proxy->validState.send(Void());
		}
		ASSERT(batch->commitVersion);
	});
}
int32_t crustacean_commit_batch_changes_coordinators(CrustaceanCommitBatch* batch) {
	return batch->stored(coordinatorsKey).get() != batch->previousCoordinators.get();
}
CrustaceanOperation* crustacean_commit_batch_change_coordinators(CrustaceanCommitBatch* batch) {
	return awaited(brokenPromiseToNever(batch->proxy->db->get().clusterInterface.changeCoordinators.getReply(
	    ChangeCoordinatorsRequest(batch->stored(coordinatorsKey).get(), batch->proxy->master.id()))));
}
void crustacean_commit_batch_missing_domains(CrustaceanCommitBatch* batch, CrustaceanDomainVisitor visitor) {
	for (int64_t tenant : batch->writers) {
		if (batch->ciphers.count(tenant) == 0) {
			visitor.visit(visitor.context, tenant);
		}
	}
}
CrustaceanOperation* crustacean_commit_batch_ask_missing_ciphers(CrustaceanCommitBatch* batch, CrustaceanBatchDomains domains) {
	const std::unordered_set<EncryptCipherDomainId> wanted(domains.first, domains.first + domains.count);
	return awaited(map(GetEncryptCipherKeys<ServerDBInfo>::getLatestEncryptCipherKeys(
	                       batch->proxy->db, wanted, BlobCipherMetrics::TLOG_POST_RESOLUTION),
	                   [batch](const CrustaceanCommitBatch::Ciphers& found) {
		                   batch->ciphers.insert(found.begin(), found.end());
		                   return Void();
	                   }));
}

int64_t crustacean_commit_batch_longest_breath(CrustaceanCommitBatch*) {
	return SERVER_KNOBS->DESIRED_TOTAL_BYTES;
}
size_t crustacean_commit_batch_mutations(CrustaceanCommitBatch* batch, size_t transaction) {
	return batch->transactions[transaction].transaction.mutations.size();
}
CrustaceanOutcome crustacean_commit_batch_open_transaction(CrustaceanCommitBatch* batch, size_t transaction) {
	return attempted([&] {
		const CommitTransactionRequest& request = batch->transactions[transaction];
		const auto& sealed = request.transaction.encryptedMutations;
		ASSERT(sealed.empty() || sealed.size() == request.transaction.mutations.size());
		batch->toCommit.addTransactionInfo(request.spanContext);
	});
}
static CrustaceanPicked pickMutation(CrustaceanCommitBatch* batch,
                                     const MutationRef& mutation,
                                     const Optional<MutationRef>& sealed) {
	batch->current = { mutation, MutationRef(), sealed, Arena() };
	batch->markChecksum(batch->current.mutation);
	return { mutation.type == MutationRef::NoOp ? 0 : mutation.type == MutationRef::ClearRange ? 2 : 1,
		     sealed.present(),
		     systemKeys.contains(mutation.param1),
		     int64_t(batch->current.mutation.expectedSize()) };
}
CrustaceanPicked crustacean_commit_batch_pick(CrustaceanCommitBatch* batch, size_t transaction, size_t position) {
	const CommitTransactionRef& from = batch->transactions[transaction].transaction;
	const auto& sealed = from.encryptedMutations;
	return pickMutation(
	    batch, from.mutations[position], sealed.empty() ? Optional<MutationRef>() : sealed[position]);
}
CrustaceanOutcome crustacean_commit_batch_check_picked(CrustaceanCommitBatch* batch) {
	return attempted([&] { ASSERT(!batch->current.mutation.isEncrypted()); });
}
void crustacean_commit_batch_address(CrustaceanCommitBatch* batch) {
	ProxyCommitData* proxy = batch->proxy;
	const MutationRef& mutation = batch->current.mutation;
	const std::vector<Tag> tags = registry(proxy).audience(mutation);
	if (isSingleKeyMutation((MutationRef::Type)mutation.type) && proxy->singleKeyMutationEvent->enabled) {
		const KeyRange shard = registry(proxy).shardAt(mutation.param1);
		const auto id = [&](size_t index) { return index < tags.size() ? int64_t(tags[index].id) : 0; };
		proxy->singleKeyMutationEvent->tag1 = id(0);
		proxy->singleKeyMutationEvent->tag2 = id(1);
		proxy->singleKeyMutationEvent->tag3 = id(2);
		proxy->singleKeyMutationEvent->shardBegin = shard.begin;
		proxy->singleKeyMutationEvent->shardEnd = shard.end;
		proxy->singleKeyMutationEvent->log();
	}
	batch->toCommit.addTags(tags);
}
void crustacean_commit_batch_charge(CrustaceanCommitBatch* batch, size_t transaction, size_t position) {
	CommitTransactionRequest& request = batch->transactions[transaction];
	if (request.commitCostEstimation.present()) {
		const MutationRef& mutation = batch->current.mutation;
		ClientTrCommitCostEstimation& estimate = request.commitCostEstimation.get();
		const auto charges = mutation.type == MutationRef::ClearRange
		                         ? registry(batch->proxy).chargeClear(mutation, position, estimate.clearIdxCosts)
		                         : registry(batch->proxy).chargeWrite(mutation, estimate.writeCosts);
		for (const CrustaceanCharge& charge : charges) {
			batch->proxy->updateSSTagCost(toUid(charge.server), request.tagSet.get(), mutation, charge.cost);
		}
	}
}
void crustacean_commit_batch_close_transaction(CrustaceanCommitBatch* batch, size_t transaction) {
	const auto& estimate = batch->transactions[transaction].commitCostEstimation;
	if (estimate.present()) {
		batch->proxy->stats.txnExpensiveClearCostEstCount += estimate.get().expensiveCostEstCount;
	}
}
void crustacean_commit_batch_write_open(CrustaceanCommitBatch* batch) {
	batch->current.written = batch->current.mutation;
	batch->toCommit.writeTypedMessage(batch->current.written);
}
void crustacean_commit_batch_write_sealed(CrustaceanCommitBatch* batch) {
	batch->current.written = batch->current.sealed.get();
	batch->toCommit.writeTypedMessage(batch->current.written);
}
CrustaceanOperation* crustacean_commit_batch_check_sealed(CrustaceanCommitBatch* batch) {
	return awaited(guarded([&]() -> Future<Void> {
		const Reference<AsyncVar<ServerDBInfo> const> db = batch->proxy->db;
		const MutationRef& sealed = batch->current.sealed.get();
		ASSERT(sealed.isEncrypted());
		const Future<TextAndHeaderCipherKeys> keys =
		    CLIENT_KNOBS->ENABLE_CONFIGURABLE_ENCRYPTION
		        ? GetEncryptCipherKeys<ServerDBInfo>::getEncryptCipherKeys(
		              db, sealed.configurableEncryptionHeader(), BlobCipherMetrics::TLOG)
		        : GetEncryptCipherKeys<ServerDBInfo>::getEncryptCipherKeys(
		              db, *sealed.encryptionHeader(), BlobCipherMetrics::TLOG);
		return map(keys, [batch](const TextAndHeaderCipherKeys& keys) {
			CrustaceanCommitBatch::Current& current = batch->current;
			const MutationRef opened = current.sealed.get().decrypt(keys, current.arena, BlobCipherMetrics::TLOG);
			ASSERT(opened.type == current.mutation.type);
			ASSERT(opened.param1 == current.mutation.param1);
			ASSERT(opened.param2 == current.mutation.param2);
			return Void();
		});
	}));
}
int64_t crustacean_commit_batch_domain(CrustaceanCommitBatch* batch) {
	return batch->domainOf(batch->current.mutation);
}
CrustaceanOutcome crustacean_commit_batch_seal(CrustaceanCommitBatch* batch, int64_t domain) {
	return attempted([&] {
		CrustaceanCommitBatch::Current& current = batch->current;
		ASSERT(batch->ciphers.count(domain) > 0);
		current.written = current.mutation.encrypt(batch->ciphers, domain, current.arena, BlobCipherMetrics::TLOG);
		ASSERT(current.written.isEncrypted());
		batch->toCommit.writeTypedMessage(current.written);
	});
}
int32_t crustacean_commit_batch_is_backed_up(CrustaceanCommitBatch* batch) {
	return registry(batch->proxy).backupRegions() > 1;
}
int32_t crustacean_commit_batch_interests_backup(CrustaceanCommitBatch* batch) {
	const MutationRef& mutation = batch->current.mutation;
	if (normalKeys.contains(mutation.param1) || mutation.param1 == metadataVersionKey) {
		return true;
	}
	if (mutation.type != MutationRef::ClearRange) {
		return systemBackupMutationMask().rangeContaining(mutation.param1).value();
	}
	auto ranges = systemBackupMutationMask().intersectingRanges(KeyRangeRef(mutation.param1, mutation.param2));
	return std::any_of(ranges.begin(), ranges.end(), [](auto range) { return range.value(); });
}
CrustaceanOutcome crustacean_commit_batch_back_up_whole(CrustaceanCommitBatch* batch) {
	return attempted([&] {
		const CrustaceanCommitBatch::Current& current = batch->current;
		if (EXPENSIVE_VALIDATION && current.mutation.type == MutationRef::ClearRange) {
			ASSERT(TenantAPI::withinSingleTenant(KeyRangeRef(current.mutation.param1, current.mutation.param2)));
		}
		ASSERT(!batch->isEncrypting() || current.written.isEncrypted());
		registry(batch->proxy)
		    .visitBackups(MutationRef(MutationRef::SetValue, current.mutation.param1, StringRef()),
		                  [&](KeyRangeRef, const std::vector<KeyRef>& destinations) {
			                  batch->recordBackup(destinations, current.written);
		                  });
	});
}
CrustaceanOutcome crustacean_commit_batch_back_up_clips(CrustaceanCommitBatch* batch) {
	return attempted([&] {
		CrustaceanCommitBatch::Current& current = batch->current;
		const KeyRangeRef cleared(current.mutation.param1, current.mutation.param2);
		registry(batch->proxy)
		    .visitBackups(current.mutation, [&](KeyRangeRef clip, const std::vector<KeyRef>& destinations) {
			    const MutationRef open(MutationRef::ClearRange, clip.begin, clip.end);
			    const MutationRef clipped =
			        !batch->isEncrypting()                              ? open
			        : current.sealed.present() && clip == cleared ? current.sealed.get()
			                                                            : open.encrypt(batch->ciphers,
			                                                                           batch->domainOf(open),
			                                                                           current.arena,
			                                                                           BlobCipherMetrics::BACKUP);
			    ASSERT(!batch->isEncrypting() || clipped.isEncrypted());
			    batch->recordBackup(destinations, clipped);
		    });
	});
}
size_t crustacean_commit_batch_backup_logs(CrustaceanCommitBatch* batch) {
	return batch->backups.size();
}
void crustacean_commit_batch_begin_backup_logs(CrustaceanCommitBatch* batch) {
	batch->backup = batch->backups.cbegin();
	batch->toCommit.addTransactionInfo(SpanContext());
}
void crustacean_commit_batch_open_backup_log(CrustaceanCommitBatch* batch) {
	batch->backupWriter = BinaryWriter(IncludeVersion(ProtocolVersion::withBackupMutations()));
	batch->backupWriter << batch->backup->second.totalSize();
	batch->backupBlock = batch->backup->second.blob_begin;
}
int32_t crustacean_commit_batch_has_backup_block(CrustaceanCommitBatch* batch) {
	return batch->backupBlock != nullptr;
}
int64_t crustacean_commit_batch_copy_backup_block(CrustaceanCommitBatch* batch) {
	const MutationListRef::Blob* block = std::exchange(batch->backupBlock, batch->backupBlock->next);
	batch->backupWriter.serializeBytes(block->data);
	return block->data.size();
}
void crustacean_commit_batch_close_backup_log(CrustaceanCommitBatch* batch) {
	const Key content = batch->backupWriter.toValue();
	crustacean_log_parts(toCrustacean(batch->backup->first),
	                     batch->commitVersion,
	                     { CLIENT_KNOBS->LOG_RANGE_BLOCK_SIZE, size_t(CLIENT_KNOBS->MUTATION_BLOCK_SIZE) },
	                     toCrustacean(content),
	                     batch,
	                     [](void* context, CrustaceanKey key, CrustaceanKey value) {
		                     CrustaceanCommitBatch& batch = *static_cast<CrustaceanCommitBatch*>(context);
		                     MutationRef part(MutationRef::SetValue, toRef(key), toRef(value));
		                     batch.markChecksum(part);
		                     batch.toCommit.addTags(registry(batch.proxy).tagsAt(part.param1));
		                     batch.toCommit.writeTypedMessage(part);
	                     });
	++batch->backup;
}
CrustaceanOutcome crustacean_commit_batch_add_idempotency_ids(CrustaceanCommitBatch* batch) {
	return attempted([&] {
		buildIdempotencyIdMutations(
		    batch->transactions,
		    batch->idempotencyIds,
		    batch->commitVersion,
		    batch->committed,
		    ConflictBatch::TransactionCommitted,
		    batch->locked,
		    [&](const KeyValue& record) {
			    MutationRef added(MutationRef::SetValue, record.key, record.value);
			    batch->markChecksum(added);
			    batch->toCommit.addTags(registry(batch->proxy).tagsAt(record.key));
			    batch->toCommit.writeTypedMessage(
			        batch->isEncrypting()
			            ? added.encrypt(batch->ciphers, batch->domainOf(added), batch->arena, BlobCipherMetrics::TLOG)
			            : added);
		    });
	});
}
size_t crustacean_commit_batch_expired_ids(CrustaceanCommitBatch* batch) {
	return batch->proxy->idempotencyClears.size();
}
CrustaceanPicked crustacean_commit_batch_pick_expired(CrustaceanCommitBatch* batch, size_t position) {
	const MutationRef& expired = batch->proxy->idempotencyClears[position];
	batch->toCommit.addTags(registry(batch->proxy).tagsAt(expired.param1));
	return pickMutation(batch, expired, Optional<MutationRef>());
}
void crustacean_commit_batch_forget_expired(CrustaceanCommitBatch* batch) {
	batch->proxy->idempotencyClears = Standalone<VectorRef<MutationRef>>();
}
void crustacean_commit_batch_finish_writing(CrustaceanCommitBatch* batch, CrustaceanBatchWritten written) {
	batch->toCommit.saveTags(batch->writtenTags);
	batch->proxy->stats.mutations += written.mutations;
	batch->proxy->stats.mutationBytes += written.bytes;
}

void crustacean_commit_batch_begin_processing(CrustaceanCommitBatch* batch) {
	crustacean_pipeline_process(pipeline(batch->proxy), batch->number);
}
void crustacean_commit_batch_start_counting(CrustaceanCommitBatch* batch) {
	batch->proxy->stats.txnCommitResolved += batch->transactions.size();
}
CrustaceanBatchVerdict crustacean_commit_batch_opening(CrustaceanCommitBatch* batch) {
	const bool isFirst = !batch->proxy->version.get();
	return { attempted([&] { batch->previousCoordinators = batch->stored(coordinatorsKey); }), isFirst };
}
int32_t crustacean_commit_batch_is_crowded(CrustaceanCommitBatch* batch) {
	return batch->isCrowded();
}
void crustacean_commit_batch_begin_waiting(CrustaceanCommitBatch* batch) {
	batch->waiting =
	    std::make_unique<Span>("MP:overMaxReadTransactionLifeVersions"_loc, batch->phase->context);
}
void crustacean_commit_batch_finish_waiting(CrustaceanCommitBatch* batch) {
	batch->waiting.reset();
}
CrustaceanOperation* crustacean_commit_batch_committed_enough(CrustaceanCommitBatch* batch) {
	return awaited(batch->proxy->committedVersion.whenAtLeast(batch->commitVersion -
	                                                          SERVER_KNOBS->MAX_READ_TRANSACTION_LIFE_VERSIONS));
}
CrustaceanOperation* crustacean_commit_batch_proxies_changed(CrustaceanCommitBatch* batch) {
	return awaited(batch->proxy->cx->onProxiesChanged());
}
CrustaceanOperation* crustacean_commit_batch_ask_committed_version(CrustaceanCommitBatch* batch) {
	return awaited(store(batch->liveVersion,
	                     batch->proxy->master.getLiveCommittedVersion.getReply(
	                         GetRawCommittedVersionRequest(batch->waiting->context, batch->debugID, invalidVersion),
	                         TaskPriority::GetLiveCommittedVersionReply)));
}
void crustacean_commit_batch_adopt_committed_version(CrustaceanCommitBatch* batch) {
	const GetRawCommittedVersionReply& live = batch->liveVersion;
	if (live.version > batch->proxy->committedVersion.get()) {
		batch->proxy->locked = live.locked;
		batch->proxy->metadataVersion = live.metadataVersion;
		batch->advanceCommitted(live.version);
	}
}
double crustacean_commit_batch_spin_delay(CrustaceanCommitBatch*) {
	return SERVER_KNOBS->PROXY_SPIN_DELAY;
}
CrustaceanOutcome crustacean_commit_batch_take_state_messages(CrustaceanCommitBatch* batch) {
	return attempted([&] { batch->stateMessages = batch->storeCommits.back().first.get(); });
}
CrustaceanOutcome crustacean_commit_batch_push(CrustaceanCommitBatch* batch) {
	return attempted([&] {
		ProxyCommitData* proxy = batch->proxy;
		const auto& messages = batch->stateMessages.messages;
		if (!messages.empty()) {
			ASSERT(!SERVER_KNOBS->ENABLE_VERSION_VECTOR ||
			       proxy->db->get().logSystemConfig.numLogs() == batch->tpcvMap.size());
			batch->toCommit.addTxsTag();
		}
		for (int index = 0; index < messages.size(); index++) {
			batch->toCommit.writeMessage(StringRef(messages[index].begin(), messages[index].size()), index != 0);
		}
		if (batch->isRecentVersion()) {
			debug_advanceMaxCommittedVersion(UID(), batch->commitVersion);
		}
		batch->commitStartTime = now();
		proxy->lastStartCommit = batch->commitStartTime;
		batch->logged = proxy->logSystem->push(
		    batch->prevVersion,
		    batch->commitVersion,
		    proxy->committedVersion.get(),
		    proxy->minKnownCommittedVersion,
		    batch->toCommit,
		    batch->phase->context,
		    batch->debugID,
		    SERVER_KNOBS->ENABLE_VERSION_VECTOR ? Optional<std::unordered_map<uint16_t, Version>>(batch->tpcvMap)
		                                        : Optional<std::unordered_map<uint16_t, Version>>());
		proxy->stats.commitBatchingEmptyMessageRatio.addMeasurement(batch->toCommit.getEmptyMessageRatio());
		crustacean_pipeline_log(pipeline(proxy), batch->number);
	});
}
void crustacean_commit_batch_release_logging(CrustaceanCommitBatch* batch) {
	crustacean_pipeline_release_logging(pipeline(batch->proxy), batch->number);
	batch->releaseLogs();
}
CrustaceanBatchPace crustacean_commit_batch_pace(CrustaceanCommitBatch* batch, double spent) {
	return { batch->operations, batch->releaseEstimate(), spent, SERVER_KNOBS->MAX_COMPUTE_DURATION_LOG_CUTOFF };
}
double crustacean_commit_batch_learn(CrustaceanCommitBatch* batch, CrustaceanBatchPace pace) {
	ProxyStats& stats = batch->proxy->stats;
	const double learned =
	    crustacean_pipeline_learn(pipeline(batch->proxy), batch->latencyBucket, pace.operations, pace.spent);
	stats.maxComputeNS = std::max<int64_t>(stats.maxComputeNS, 1e9 * learned);
	stats.minComputeNS = std::min<int64_t>(stats.minComputeNS, 1e9 * learned);
	return learned;
}
void crustacean_commit_batch_report_slow(CrustaceanCommitBatch* batch, CrustaceanBatchPace pace, double learned) {
	TraceEvent(SevInfo, "LongComputeDuration", batch->proxy->dbgid)
	    .suppressFor(10.0)
	    .detail("EstimatedComputeDuration", pace.estimate)
	    .detail("ComputeDuration", pace.spent)
	    .detail("ComputePerOperation",
	            std::min(SERVER_KNOBS->MAX_COMPUTE_PER_OPERATION, pace.spent / batch->operations))
	    .detail("LatencyBucket", batch->latencyBucket)
	    .detail("UpdatedComputePerOperationEstimate", learned)
	    .detail("BatchBytes", batch->bytes)
	    .detail("BatchOperations", batch->operations);
}

CrustaceanOperation* crustacean_commit_batch_logged(CrustaceanCommitBatch* batch) {
	return awaited(batch->logged);
}
CrustaceanOperation* crustacean_commit_batch_overtaken(CrustaceanCommitBatch* batch) {
	return awaited(batch->proxy->committedVersion.whenAtLeast(batch->commitVersion + 1));
}
void crustacean_commit_batch_adopt_known_committed(CrustaceanCommitBatch* batch) {
	if (!SERVER_KNOBS->ENABLE_VERSION_VECTOR_TLOG_UNICAST) {
		batch->proxy->minKnownCommittedVersion =
		    std::max(batch->proxy->minKnownCommittedVersion, batch->logged.get());
	}
}
void crustacean_commit_batch_note_latency(CrustaceanCommitBatch* batch) {
	batch->proxy->lastCommitLatency = now() - batch->commitStartTime;
	batch->proxy->lastCommitTime = std::max(batch->proxy->lastCommitTime.get(), batch->commitStartTime);
}
CrustaceanOutcome crustacean_commit_batch_pop_state_messages(CrustaceanCommitBatch* batch) {
	return attempted([&] {
		const Version popped = batch->stateMessages.popTo;
		const bool discards = crustacean_proxy_record_pop(
		    portedProxy(batch->proxy), batch->commitVersion, popped, SERVER_KNOBS->MAX_TXS_POP_VERSION_HISTORY);
		if (discards) {
			TraceEvent(SevWarnAlways, "DiscardingTxsPopHistory").suppressFor(1.0);
		}
		batch->proxy->logSystem->popTxs(popped);
	});
}

void crustacean_commit_batch_confirm_version(CrustaceanCommitBatch* batch) {
	if (batch->isRecentVersion()) {
		debug_advanceMinCommittedVersion(UID(), batch->commitVersion);
	}
}
CrustaceanOutcome crustacean_commit_batch_acknowledge_store(CrustaceanCommitBatch* batch) {
	return attempted([&] { batch->acknowledgeStore(); });
}
int32_t crustacean_commit_batch_needs_announcement(CrustaceanCommitBatch* batch) {
	return crustacean_pipeline_persist_needs_report(pipeline(batch->proxy), batch->number);
}
CrustaceanOperation* crustacean_commit_batch_announce(CrustaceanCommitBatch* batch) {
	return awaited(batch->proxy->master.reportLiveCommittedVersion.getReply(
	    ReportRawCommittedVersionRequest(
	        batch->commitVersion,
	        batch->lockedAfter,
	        batch->metadataVersionAfter,
	        batch->proxy->minKnownCommittedVersion,
	        batch->prevVersion,
	        SERVER_KNOBS->ENABLE_VERSION_VECTOR ? Optional<std::set<Tag>>(batch->writtenTags)
	                                            : Optional<std::set<Tag>>()),
	    TaskPriority::ProxyMasterVersionReply));
}
CrustaceanOutcome crustacean_commit_batch_advance_committed(CrustaceanCommitBatch* batch) {
	return attempted([&] {
		ProxyCommitData* proxy = batch->proxy;
		if (batch->commitVersion > proxy->committedVersion.get()) {
			proxy->locked = batch->lockedAfter;
			proxy->metadataVersion = batch->metadataVersionAfter;
			batch->advanceCommitted(batch->commitVersion);
			if (SERVER_KNOBS->ENABLE_VERSION_VECTOR_TLOG_UNICAST) {
				ASSERT(batch->logged.isReady());
				proxy->minKnownCommittedVersion = std::max(proxy->minKnownCommittedVersion, batch->logged.get());
			}
		}
	});
}
void crustacean_commit_batch_begin_answers(CrustaceanCommitBatch* batch) {
	crustacean_pipeline_answer(pipeline(batch->proxy), batch->number);
}
int32_t crustacean_commit_batch_is_repeatable(CrustaceanCommitBatch* batch, size_t transaction) {
	return batch->transactions[transaction].idempotencyId.valid();
}
int32_t crustacean_commit_batch_wants_conflicts(CrustaceanCommitBatch* batch, size_t transaction) {
	return batch->transactions[transaction].transaction.report_conflicting_keys;
}
void crustacean_commit_batch_answer_committed(CrustaceanCommitBatch* batch, size_t transaction) {
	batch->transactions[transaction].reply.send(
	    CommitID(batch->commitVersion, transaction, batch->metadataVersionAfter));
}
CrustaceanOutcome crustacean_commit_batch_answer_conflicts(CrustaceanCommitBatch* batch, size_t transaction) {
	return attempted([&] {
		struct Report {
			std::vector<ResolveTransactionBatchReply>& resolution;
			Standalone<VectorRef<int>> conflicting;
		};
		Report report{ batch->resolution, {} };
		crustacean_dispatch_conflicts(
		    batch->dispatch.get(),
		    transaction,
		    { &report,
		      [](void* context, size_t resolver, size_t position) -> CrustaceanReported {
			      const VectorRef<int>& reported =
			          static_cast<Report*>(context)->resolution[resolver].conflictingKeyRangeMap[position];
			      return { reported.begin(), size_t(reported.size()) };
		      },
		      [](void* context, uint32_t read) {
			      auto& conflicting = static_cast<Report*>(context)->conflicting;
			      conflicting.push_back(conflicting.arena(), read);
		      } });
		ASSERT(report.conflicting.size());
		batch->transactions[transaction].reply.send(CommitID(
		    invalidVersion, transaction, Optional<Value>(), Optional<Standalone<VectorRef<int>>>(report.conflicting)));
	});
}
void crustacean_commit_batch_refuse_commit(CrustaceanCommitBatch* batch, size_t transaction, CrustaceanBatchRefusal refusal) {
	batch->transactions[transaction].reply.sendError(
	    refusal == CrustaceanBatchRefusal::TooOld ? transaction_too_old() : not_committed());
}
CrustaceanOutcome crustacean_commit_batch_check_answered(CrustaceanCommitBatch* batch, size_t transaction) {
	return attempted([&] { ASSERT(batch->transactions[transaction].reply.isSet()); });
}
void crustacean_commit_batch_record_latency(CrustaceanCommitBatch* batch, size_t transaction, double ended) {
	ProxyCommitData* proxy = batch->proxy;
	const double duration = ended - batch->transactions[transaction].requestTime();
	proxy->stats.commitLatencySample.addMeasurement(duration);
	if (proxy->latencyBandConfig.present()) {
		const int64_t largest = proxy->latencyBandConfig.get().commitConfig.maxCommitBytes.orDefault(
		    std::numeric_limits<int>::max());
		proxy->stats.commitLatencyBands.addMeasurement(duration, 1, Filtered(batch->maxTransactionBytes > largest));
	}
}
void crustacean_commit_batch_expect_ids(CrustaceanCommitBatch* batch, uint8_t page, int16_t count) {
	batch->proxy->expectedIdempotencyIdCountForKey.send(
	    ExpectedIdempotencyIdCountForKey{ batch->commitVersion, count, page });
}
void crustacean_commit_batch_count_answers(CrustaceanCommitBatch* batch, size_t committed) {
	ProxyStats& stats = batch->proxy->stats;
	++stats.commitBatchOut;
	stats.txnCommitOut += batch->transactions.size();
	stats.txnConflicts += batch->transactions.size() - committed;
	stats.txnCommitOutSuccess += committed;
}
double crustacean_commit_batch_since_coalesced(CrustaceanCommitBatch* batch) {
	return now() - batch->proxy->lastCoalesceTime;
}
double crustacean_commit_batch_coalesce_interval(CrustaceanCommitBatch*) {
	return SERVER_KNOBS->RESOLVER_COALESCE_TIME;
}
size_t crustacean_commit_batch_regions(CrustaceanCommitBatch* batch) {
	return crustacean_resolvers_regions(crustacean(batch->proxy).resolverMap.get());
}
void crustacean_commit_batch_coalesce(CrustaceanCommitBatch* batch) {
	CrustaceanResolvers* resolvers = crustacean(batch->proxy).resolverMap.get();
	batch->proxy->lastCoalesceTime = now();
	crustacean_resolvers_forget_before(resolvers,
	                                   batch->prevVersion - SERVER_KNOBS->MAX_WRITE_TRANSACTION_LIFE_VERSIONS);
	if (EXPENSIVE_VALIDATION) {
		crustacean_resolvers_assert_coalesced(resolvers);
	}
}
void crustacean_commit_batch_report_regions(CrustaceanCommitBatch* batch) {
	TraceEvent("KeyResolverSize", batch->proxy->dbgid).detail("Size", crustacean_commit_batch_regions(batch));
}
void crustacean_commit_batch_adapt_interval(CrustaceanCommitBatch* batch) {
	ProxyCommitData* proxy = batch->proxy;
	proxy->commitBatchInterval =
	    crustacean_pipeline_interval(pipeline(proxy), proxy->commitBatchInterval, now() - batch->startTime);
	proxy->stats.commitBatchingWindowSize.addMeasurement(proxy->commitBatchInterval);
}
CrustaceanOperation* crustacean_commit_batch_released(CrustaceanCommitBatch* batch) {
	return awaited(batch->released);
}
}

static Future<Void> commitBatch(ProxyCommitData* proxy,
                                std::vector<CommitTransactionRequest>&& transactions,
                                int memoryBytes) {
	getCurrentLineage()->modify(&TransactionLineage::operation) = TransactionLineage::Operation::Commit;
	const uint64_t id[2] = { proxy->dbgid.first(), proxy->dbgid.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_commit_batch_commit(new CrustaceanCommitBatch(proxy, std::move(transactions), memoryBytes), id, completion);
	});
}
