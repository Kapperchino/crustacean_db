#pragma once
#include "CrustaceanCommitBatch.h"
#include "CrustaceanFlow.h"
#include "CrustaceanIncoming.h"

enum class CrustaceanProxyCall : uint32_t { News, Failure, Batch, Snapshot, Exclusion, State };

struct CrustaceanProxyRoll {
	int32_t isListed;
	uint64_t recruited, published, known;
};
struct CrustaceanProxyMemoryRule {
	int64_t hardLimit, serverLimit;
	double share, scale;
};
struct CrustaceanProxyBatchRule {
	int32_t least, most;
	double base, power;
};

struct CrustaceanProxyOffice : NonCopyable {
	typedef std::pair<std::vector<CommitTransactionRequest>, int> Batch;

	struct Room {
		Room(const CommitProxyInterface& proxy,
		     const InitializeCommitProxyRequest& request,
		     Reference<AsyncVar<ServerDBInfo> const> db)
		  : data(proxy.id(),
		         request.master,
		         proxy.getConsistentReadVersion,
		         request.recoveryTransactionVersion,
		         proxy.commit,
		         db,
		         request.firstProxy,
		         request.encryptMode,
		         proxy.provisional,
		         request.commitProxyIndex),
		    onError(transformError(actorCollection(addActor.getFuture()), broken_promise(), tlog_failed())) {}

		ProxyState data;
		PromiseStream<Batch> batches;
		Future<Void> batcher;
		Future<Void> lastCommit = Void();
		PromiseStream<Future<Void>> addActor;
		Future<Void> onError;
		Future<Void> news;
		int64_t memoryLimit = 0;
	};

	CrustaceanProxyOffice(const CommitProxyInterface& proxy,
	                      const InitializeCommitProxyRequest& request,
	                      const Reference<AsyncVar<ServerDBInfo> const>& db,
	                      const std::string& whitelist)
	  : proxy(proxy), request(request), db(db), whitelist(whitelist) {}

	const ServerDBInfo& info() const { return ownDb->get(); }
	CrustaceanFront& front() { return *room->data.front; }
	bool isOurs() { return request.masterLifetime.isEqual(info().masterLifetime); }
	void openLogSystem() {
		room->data.logSystem = ILogSystem::fromServerDBInfo(proxy.id(), info(), false, room->addActor);
	}

	const CommitProxyInterface proxy;
	InitializeCommitProxyRequest request;
	const Reference<AsyncVar<ServerDBInfo> const> db;
	const std::string whitelist;
	const Reference<AsyncVar<ServerDBInfo>> ownDb = makeReference<AsyncVar<ServerDBInfo>>();
	std::unique_ptr<Room> room;
	Optional<Batch> batch;
	Optional<ProxySnapRequest> snapshot;
	Optional<ExclusionSafetyCheckRequest> exclusion;
	Optional<TxnStateRequest> state;
};

extern "C" {
uint64_t crustacean_proxy_office_hold(CrustaceanProxyOffice*, CrustaceanCompletion);
int64_t crustacean_proxy_memory_limit(CrustaceanProxyMemoryRule);
int32_t crustacean_proxy_batch_bytes(CrustaceanProxyBatchRule, size_t proxies);

void crustacean_proxy_office_drop(CrustaceanProxyOffice* office) {
	delete office;
}
void crustacean_proxy_office_enter(CrustaceanProxyOffice* office) {
	const CommitProxyInterface& proxy = office->proxy;
	office->room = std::make_unique<CrustaceanProxyOffice::Room>(proxy, office->request, office->ownDb);
	TraceEvent("CPEncryptionAtRestMode", proxy.id()).detail("Mode", office->room->data.encryptMode);
	office->room->addActor.send(waitFailureServer(proxy.waitFailure.getFuture()));
	office->room->addActor.send(traceRole(Role::COMMIT_PROXY, proxy.id()));
}
void crustacean_proxy_office_leave(CrustaceanProxyOffice* office) {
	office->room.reset();
}
int32_t crustacean_proxy_office_is_ready(CrustaceanProxyOffice* office) {
	const ServerDBInfo& info = office->info();
	return office->isOurs() && info.recoveryState >= RecoveryState::RECOVERY_TRANSACTION &&
	       (!office->room->data.encryptMode.isEncryptionEnabled() || info.client.encryptKeyProxy.present());
}
CrustaceanOperation* crustacean_proxy_office_own_news(CrustaceanProxyOffice* office) {
	return awaited(office->ownDb->onChange());
}
CrustaceanOutcome crustacean_proxy_office_open(CrustaceanProxyOffice* office) {
	return attempted([&] {
		CrustaceanProxyOffice::Room& room = *office->room;
		ProxyState& data = room.data;
		const CommitProxyInterface& proxy = office->proxy;
		room.news = office->ownDb->onChange();
		data.resolvers = office->info().resolvers;
		data.localTLogCount = office->info().logSystemConfig.numLogs();
		ASSERT(data.resolvers.size() != 0);
		for (const ResolverInterface& resolver : data.resolvers) {
			data.stats.resolverDist.push_back(Histogram::getHistogram(
			    "CommitProxy"_sr, "ToResolver_" + resolver.id().toString(), Histogram::Unit::milliseconds));
		}
		const auto map = SERVER_KNOBS->PROXY_USE_RESOLVER_PRIVATE_MUTATIONS ? crustacean_resolvers_sharing_system_keys
		                                                                    : crustacean_resolvers_assigning_every_key;
		data.resolverMap.reset(map(data.resolvers.size()));
		office->openLogSystem();
		data.logAdapter = new LogSystemDiskQueueAdapter(data.logSystem, Reference<AsyncVar<PeekTxsInfo>>(), 1, false);
		data.txnStateStore = keyValueStoreLogSystem(data.logAdapter,
		                                            office->ownDb,
		                                            proxy.id(),
		                                            2e9,
		                                            true,
		                                            true,
		                                            true,
		                                            office->request.encryptMode.isEncryptionEnabled());
		data.front = std::make_unique<CrustaceanFront>(
		    data, registry(&data), proxy, room.addActor, StringRef(office->whitelist));
		data.updateLatencyBandConfig(office->info().latencyBandConfig);
		room.memoryLimit =
		    crustacean_proxy_memory_limit({ SERVER_KNOBS->COMMIT_BATCHES_MEM_BYTES_HARD_LIMIT,
		                                    SERVER_KNOBS->SERVER_MEM_LIMIT,
		                                    SERVER_KNOBS->COMMIT_BATCHES_MEM_FRACTION_OF_TOTAL,
		                                    SERVER_KNOBS->COMMIT_BATCHES_MEM_TO_TOTAL_MEM_SCALE_FACTOR });
		TraceEvent(SevInfo, "CommitBatchesMemoryLimit").detail("BytesLimit", room.memoryLimit);
		for (const auto service : { crustacean_proxy_follow_remote_logs,
		                            crustacean_proxy_serve_tenant_ids,
		                            crustacean_proxy_serve_locations,
		                            crustacean_proxy_serve_granules,
		                            crustacean_proxy_serve_rejoins,
		                            crustacean_proxy_relay_metrics,
		                            crustacean_proxy_report_costs,
		                            crustacean_proxy_log_burstiness }) {
			room.addActor.send(data.front->run(service));
		}
		Database database = openDBOnServer(office->ownDb);
		if (office->request.firstProxy) {
			room.addActor.send(recurringAsync(
			    [database]() {
				    return cleanIdempotencyIds(database, SERVER_KNOBS->IDEMPOTENCY_IDS_MIN_AGE_SECONDS);
			    },
			    SERVER_KNOBS->IDEMPOTENCY_IDS_CLEANER_POLLING_INTERVAL,
			    true,
			    SERVER_KNOBS->IDEMPOTENCY_IDS_CLEANER_POLLING_INTERVAL));
		}
		room.addActor.send(holdWhile(database, data.front->run(crustacean_proxy_expire_idempotency_ids)));
		if (SERVER_KNOBS->STORAGE_QUOTA_ENABLED) {
			room.addActor.send(data.front->run(crustacean_proxy_learn_quotas));
		}
		registry(&data).open(data.txnStateStore, data.dbgid);
	});
}
CrustaceanOperation* crustacean_proxy_office_recovered(CrustaceanProxyOffice* office) {
	return awaited(success(office->room->data.txnStateStore->readValue(StringRef())));
}
void crustacean_proxy_office_begin_batching(CrustaceanProxyOffice* office) {
	CrustaceanProxyOffice::Room& room = *office->room;
	const int bytes = crustacean_proxy_batch_bytes({ SERVER_KNOBS->COMMIT_TRANSACTION_BATCH_BYTES_MIN,
	                                                 SERVER_KNOBS->COMMIT_TRANSACTION_BATCH_BYTES_MAX,
	                                                 SERVER_KNOBS->COMMIT_TRANSACTION_BATCH_BYTES_SCALE_BASE,
	                                                 SERVER_KNOBS->COMMIT_TRANSACTION_BATCH_BYTES_SCALE_POWER },
	                                               office->info().client.commitProxies.size());
	room.batcher = office->front().batchCommits(room.batches, bytes, room.memoryLimit);
}
CrustaceanOperation* crustacean_proxy_office_listen(CrustaceanProxyOffice* office, CrustaceanProxyCall call) {
	switch (call) {
	case CrustaceanProxyCall::News:
		return awaited(office->room->news);
	case CrustaceanProxyCall::Failure:
		return awaited(office->room->onError);
	case CrustaceanProxyCall::Batch:
		return new CrustaceanIncoming<CrustaceanProxyOffice::Batch>(office->room->batches.getFuture(), office->batch);
	case CrustaceanProxyCall::Snapshot:
		return new CrustaceanIncoming<ProxySnapRequest>(office->proxy.proxySnapReq.getFuture(), office->snapshot);
	case CrustaceanProxyCall::Exclusion:
		return new CrustaceanIncoming<ExclusionSafetyCheckRequest>(office->proxy.exclusionSafetyCheckReq.getFuture(),
		                                                           office->exclusion);
	case CrustaceanProxyCall::State:
		return new CrustaceanIncoming<TxnStateRequest>(office->proxy.txnState.getFuture(), office->state);
	}
	UNREACHABLE();
}
void crustacean_proxy_office_follow_news(CrustaceanProxyOffice* office) {
	office->room->news = office->ownDb->onChange();
}
int32_t crustacean_proxy_office_era(CrustaceanProxyOffice* office) {
	const RecoveryState state = office->info().recoveryState;
	return !office->isOurs() || state < RecoveryState::RECOVERY_TRANSACTION ? 0
	       : state < RecoveryState::ACCEPTING_COMMITS                       ? 1
	                                                                        : 2;
}
CrustaceanOutcome crustacean_proxy_office_adopt_log_system(CrustaceanProxyOffice* office) {
	return attempted([&] {
		ProxyState& data = office->room->data;
		office->openLogSystem();
		for (const auto& [tag, popped] : data.tag_popped) {
			data.logSystem->pop(popped, tag);
		}
		data.logSystem->popTxs(crustacean_proxy_last_pop(portedProxy(&data)), tagLocalityRemoteLog);
	});
}
void crustacean_proxy_office_adopt_latency_bands(CrustaceanProxyOffice* office) {
	office->room->data.updateLatencyBandConfig(office->info().latencyBandConfig);
}
int32_t crustacean_proxy_office_is_filled(CrustaceanProxyOffice* office) {
	return !office->batch.get().first.empty();
}
int32_t crustacean_proxy_office_is_idle(CrustaceanProxyOffice* office) {
	return office->room->lastCommit.isReady();
}
void crustacean_proxy_office_commit(CrustaceanProxyOffice* office) {
	CrustaceanProxyOffice::Room& room = *office->room;
	CrustaceanProxyOffice::Batch batch = std::exchange(office->batch, {}).get();
	room.lastCommit = transformError(
	    timeoutError(commitBatch(&room.data, std::move(batch.first), batch.second), SERVER_KNOBS->COMMIT_PROXY_LIVENESS_TIMEOUT),
	    timed_out(),
	    failed_to_progress());
	room.addActor.send(room.lastCommit);
}
void crustacean_proxy_office_skip_batch(CrustaceanProxyOffice* office) {
	office->batch.reset();
}
void crustacean_proxy_office_take_snapshot(CrustaceanProxyOffice* office) {
	TraceEvent(SevDebug, "SnapMasterEnqueue").log();
	office->room->addActor.send(office->front().takeSnapshot(std::exchange(office->snapshot, {}).get()));
}
void crustacean_proxy_office_check_exclusion(CrustaceanProxyOffice* office) {
	office->room->addActor.send(office->front().checkExclusion(std::exchange(office->exclusion, {}).get()));
}
void crustacean_proxy_office_receive_state(CrustaceanProxyOffice* office) {
	office->room->addActor.send(office->front().receiveState(std::exchange(office->state, {}).get()));
}
CrustaceanProxyRoll crustacean_proxy_office_roll(CrustaceanProxyOffice* office) {
	const ServerDBInfo& info = office->db->get();
	const auto& proxies = info.client.commitProxies;
	return { std::count(proxies.begin(), proxies.end(), office->proxy) != 0,
		     office->request.recoveryCount,
		     info.recoveryCount,
		     office->info().recoveryCount };
}
void crustacean_proxy_office_adopt_news(CrustaceanProxyOffice* office) {
	office->ownDb->set(office->db->get());
}
CrustaceanOperation* crustacean_proxy_office_news(CrustaceanProxyOffice* office) {
	return awaited(office->db->onChange());
}
void crustacean_proxy_office_report_end(CrustaceanProxyOffice* office, int32_t severity, CrustaceanOutcome fault) {
	TraceEvent(Severity(severity), "CommitProxyTerminated", office->proxy.id()).errorUnsuppressed(toError(fault));
}
}

Future<Void> commitProxyServer(CommitProxyInterface const& proxy,
                               InitializeCommitProxyRequest const& request,
                               Reference<AsyncVar<ServerDBInfo> const> const& db,
                               std::string const& whitelist) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_proxy_office_hold(new CrustaceanProxyOffice(proxy, request, db, whitelist), completion);
	});
}
