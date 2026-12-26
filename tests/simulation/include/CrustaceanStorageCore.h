#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanIncoming.h"

class CrustaceanCounter : NonCopyable {
public:
	virtual ~CrustaceanCounter() = default;
	virtual CrustaceanOperation* asked() = 0;
	virtual void admit() = 0;
};

template <class Request, class Admit>
class CrustaceanRequestCounter final : public CrustaceanCounter {
public:
	CrustaceanRequestCounter(FutureStream<Request> stream, Admit admission) : stream(stream), admission(admission) {}

	CrustaceanOperation* asked() override { return new CrustaceanIncoming<Request>(stream, request); }
	void admit() override {
		const Request asked = std::exchange(request, Optional<Request>()).get();
		admission(asked);
	}

private:
	const FutureStream<Request> stream;
	const Admit admission;
	Optional<Request> request;
};

extern "C" {
void crustacean_storage_counter_drop(CrustaceanCounter* self) {
	delete self;
}
CrustaceanOperation* crustacean_storage_counter_asked(CrustaceanCounter* self) {
	return self->asked();
}
void crustacean_storage_counter_admit(CrustaceanCounter* self) {
	self->admit();
}
uint64_t crustacean_storage_counter_run(CrustaceanCounter*, CrustaceanCompletion);
}

template <class Request, class Admit>
static Future<Void> attend(FutureStream<Request> stream, Admit admission) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_counter_run(new CrustaceanRequestCounter<Request, Admit>(stream, admission),
		                                      completion);
	});
}

Future<Void> serveGetValueRequests(StorageServer* self, FutureStream<GetValueRequest> const& stream) {
	getCurrentLineage()->modify(&TransactionLineage::operation) = TransactionLineage::Operation::GetValue;
	return attend(stream, [self](GetValueRequest const& req) {
		if (req.options.present() && req.options.get().debugID.present()) {
			g_traceBatch.addEvent("GetValueDebug", req.options.get().debugID.get().first(), "storageServer.received");
		}
		self->actors.add(self->readGuard(req, getValueQ));
	});
}
Future<Void> serveGetKeyValuesRequests(StorageServer* self, FutureStream<GetKeyValuesRequest> const& stream) {
	getCurrentLineage()->modify(&TransactionLineage::operation) = TransactionLineage::Operation::GetKeyValues;
	return attend(stream, [self](GetKeyValuesRequest const& req) {
		self->actors.add(self->readGuard(req, getKeyValuesQ));
	});
}
Future<Void> serveGetMappedKeyValuesRequests(StorageServer* self,
                                             FutureStream<GetMappedKeyValuesRequest> const& stream) {
	getCurrentLineage()->modify(&TransactionLineage::operation) = TransactionLineage::Operation::GetKeyValues;
	return attend(stream, [self](GetMappedKeyValuesRequest const& req) {
		self->actors.add(self->readGuard(req, getMappedKeyValuesQ));
	});
}
Future<Void> serveGetKeyValuesStreamRequests(StorageServer* self,
                                             FutureStream<GetKeyValuesStreamRequest> const& stream) {
	return attend(stream,
	              [self](GetKeyValuesStreamRequest const& req) { self->actors.add(getKeyValuesStreamQ(self, req)); });
}
Future<Void> serveGetKeyRequests(StorageServer* self, FutureStream<GetKeyRequest> const& stream) {
	getCurrentLineage()->modify(&TransactionLineage::operation) = TransactionLineage::Operation::GetKey;
	return attend(stream,
	              [self](GetKeyRequest const& req) { self->actors.add(self->readGuard(req, getKeyQ)); });
}
Future<Void> serveChangeFeedStreamRequests(StorageServer* self, FutureStream<ChangeFeedStreamRequest> const& stream) {
	return attend(stream, [self](ChangeFeedStreamRequest const& req) {
		self->actors.add(changeFeedStreamQ(self, req) || stopChangeFeedOnMove(self, req));
	});
}
Future<Void> serveOverlappingChangeFeedsRequests(StorageServer* self,
                                                 FutureStream<OverlappingChangeFeedsRequest> const& stream) {
	return attend(stream, [self](OverlappingChangeFeedsRequest const& req) {
		self->actors.add(self->readGuard(req, overlappingChangeFeedsQ));
	});
}
Future<Void> serveChangeFeedPopRequests(StorageServer* self, FutureStream<ChangeFeedPopRequest> const& stream) {
	return attend(stream, [self](ChangeFeedPopRequest const& req) {
		self->actors.add(self->readGuard(req, changeFeedPopQ));
	});
}
Future<Void> serveChangeFeedVersionUpdateRequests(StorageServer* self,
                                                  FutureStream<ChangeFeedVersionUpdateRequest> const& stream) {
	return attend(stream, [self](ChangeFeedVersionUpdateRequest const& req) {
		self->actors.add(self->readGuard(req, changeFeedVersionUpdateQ));
	});
}

class CrustaceanPacer : NonCopyable {
public:
	explicit CrustaceanPacer(StorageServer* data) : data(data) {}

	StorageServer* const data;
	Transaction transaction;
};

struct CrustaceanLagTuning {
	double interval;
	int64_t versions;
	int32_t checks;
};

extern "C" {
void crustacean_storage_pacer_drop(CrustaceanPacer* self) {
	delete self;
}
CrustaceanLagTuning crustacean_storage_pacer_tuning(CrustaceanPacer*) {
	return { SERVER_KNOBS->BEHIND_CHECK_DELAY, SERVER_KNOBS->BEHIND_CHECK_VERSIONS, SERVER_KNOBS->BEHIND_CHECK_COUNT };
}
void crustacean_storage_pacer_open_read(CrustaceanPacer* self) {
	self->transaction = Transaction(self->data->cx);
}
CrustaceanOperation* crustacean_storage_pacer_newest_committed(CrustaceanPacer* self) {
	return awaited(guarded([&]() -> Future<Version> {
		self->transaction.setOption(FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE);
		self->transaction.setOption(FDBTransactionOptions::LOCK_AWARE);
		return self->transaction.getRawReadVersion();
	}));
}
CrustaceanOperation* crustacean_storage_pacer_recover(CrustaceanPacer* self, CrustaceanOutcome fault) {
	return awaited(self->transaction.onError(toError(fault)));
}
int64_t crustacean_storage_pacer_version(CrustaceanPacer* self) {
	return self->data->version.get();
}
void crustacean_storage_pacer_set_lag(CrustaceanPacer* self, uint32_t isLarge) {
	self->data->versionBehind = isLarge;
}
uint64_t crustacean_storage_pacer_run(CrustaceanPacer*, const uint64_t server[2], CrustaceanCompletion);
}

Future<Void> checkBehind(StorageServer* data) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_pacer_run(new CrustaceanPacer(data), server, completion);
	});
}

enum class CrustaceanCoreEvent : uint32_t {
	TrafficDue,
	ServersChanged,
	ShardStateAsked,
	QueueAsked,
	EngineAsked,
	Updated,
	CheckpointAsked,
	CheckpointFetched,
	CostReported,
	CheckpointRowsFetched,
	AuditAsked,
	StatisticsDue,
	HotShardsAsked,
	CheckSumAsked,
	MemberFinished
};
enum class CrustaceanCoreAudit : uint32_t { Invalid, Replicas, Shard, Unknown };

struct CrustaceanCostReport {
	uint32_t isNewReporter;
	double posted;
	double latest;
};

struct CrustaceanCoreRequests {
	void forget(CrustaceanCoreEvent event) {
		switch (event) {
		case CrustaceanCoreEvent::ShardStateAsked:
			shardState = GetShardStateRequest();
			break;
		case CrustaceanCoreEvent::QueueAsked:
			queue = StorageQueuingMetricsRequest();
			break;
		case CrustaceanCoreEvent::EngineAsked:
			engine = ReplyPromise<KeyValueStoreType>();
			break;
		case CrustaceanCoreEvent::CheckpointAsked:
			checkpoint = GetCheckpointRequest();
			break;
		case CrustaceanCoreEvent::CheckpointFetched:
			fetchedCheckpoint = FetchCheckpointRequest();
			break;
		case CrustaceanCoreEvent::CostReported:
			cost = UpdateCommitCostRequest();
			break;
		case CrustaceanCoreEvent::CheckpointRowsFetched:
			checkpointRows = FetchCheckpointKeyValuesRequest();
			break;
		case CrustaceanCoreEvent::AuditAsked:
			audit = AuditStorageRequest();
			break;
		case CrustaceanCoreEvent::HotShardsAsked:
			hotShards = GetHotShardsRequest();
			break;
		case CrustaceanCoreEvent::CheckSumAsked:
			checkSum = GetStorageCheckSumRequest();
			break;
		default:
			break;
		}
	}

	GetShardStateRequest shardState;
	StorageQueuingMetricsRequest queue;
	ReplyPromise<KeyValueStoreType> engine;
	GetCheckpointRequest checkpoint;
	FetchCheckpointRequest fetchedCheckpoint;
	UpdateCommitCostRequest cost;
	FetchCheckpointKeyValuesRequest checkpointRows;
	AuditStorageRequest audit;
	GetHotShardsRequest hotShards;
	GetStorageCheckSumRequest checkSum;
};

class CrustaceanStorageCore : NonCopyable {
public:
	CrustaceanStorageCore(StorageServer* data,
	                      StorageServerInterface const& interface,
	                      CrustaceanCoreRequests& requests)
	  : data(data), interface(interface), requests(requests),
	    statisticsDue(delay(SERVER_KNOBS->FASTRESTORE_UPDATE_PROCESS_STATS_INTERVAL)) {}

	void open() {
		ActorCollection& actors = data->actors;
		actors.add(updateStorage(data));
		actors.add(waitFailureServer(interface.waitFailure.getFuture()));
		actors.add(data->otherError.getFuture());
		actors.add(metricsCore(data, interface));
		actors.add(watchSampleRecovery(data));
		actors.add(checkBehind(data));
		actors.add(serveGetValueRequests(data, interface.getValue.getFuture()));
		actors.add(serveGetKeyValuesRequests(data, interface.getKeyValues.getFuture()));
		actors.add(serveGetMappedKeyValuesRequests(data, interface.getMappedKeyValues.getFuture()));
		actors.add(serveGetKeyValuesStreamRequests(data, interface.getKeyValuesStream.getFuture()));
		actors.add(serveGetKeyRequests(data, interface.getKey.getFuture()));
		actors.add(serveWatchValueRequests(data, interface.watchValue.getFuture()));
		actors.add(serveChangeFeedStreamRequests(data, interface.changeFeedStream.getFuture()));
		actors.add(serveOverlappingChangeFeedsRequests(data, interface.overlappingChangeFeeds.getFuture()));
		actors.add(serveChangeFeedPopRequests(data, interface.changeFeedPop.getFuture()));
		actors.add(serveChangeFeedVersionUpdateRequests(data, interface.changeFeedVersionUpdate.getFuture()));
		actors.add(traceRole(Role::STORAGE_SERVER, interface.id()));
		actors.add(reportStorageServerState(data));
		actors.add(storageEngineConsistencyCheck(data));
		data->transactionTagCounter.startNewInterval();
		StorageServer* const server = data;
		actors.add(recurring([server]() { server->transactionTagCounter.startNewInterval(); },
		                     SERVER_KNOBS->TAG_MEASUREMENT_INTERVAL));
		data->coreStarted.send(Void());
	}

	template <class Request>
	CrustaceanOperation* incoming(RequestStream<Request> const& stream, Request& request) {
		return new CrustaceanIncoming<Request, Request>(stream.getFuture(), request);
	}
	CrustaceanOperation* occurred(CrustaceanCoreEvent event) {
		switch (event) {
		case CrustaceanCoreEvent::TrafficDue:
			return awaited(trafficDue);
		case CrustaceanCoreEvent::ServersChanged:
			return awaited(serversChanged);
		case CrustaceanCoreEvent::ShardStateAsked:
			return incoming(interface.getShardState, requests.shardState);
		case CrustaceanCoreEvent::QueueAsked:
			return incoming(interface.getQueuingMetrics, requests.queue);
		case CrustaceanCoreEvent::EngineAsked:
			return incoming(interface.getKeyValueStoreType, requests.engine);
		case CrustaceanCoreEvent::Updated:
			return awaited(updated);
		case CrustaceanCoreEvent::CheckpointAsked:
			return incoming(interface.checkpoint, requests.checkpoint);
		case CrustaceanCoreEvent::CheckpointFetched:
			return incoming(interface.fetchCheckpoint, requests.fetchedCheckpoint);
		case CrustaceanCoreEvent::CostReported:
			return incoming(interface.updateCommitCostRequest, requests.cost);
		case CrustaceanCoreEvent::CheckpointRowsFetched:
			return incoming(interface.fetchCheckpointKeyValues, requests.checkpointRows);
		case CrustaceanCoreEvent::AuditAsked:
			return incoming(interface.auditStorage, requests.audit);
		case CrustaceanCoreEvent::StatisticsDue:
			return awaited(statisticsDue);
		case CrustaceanCoreEvent::HotShardsAsked:
			return incoming(interface.getHotShards, requests.hotShards);
		case CrustaceanCoreEvent::CheckSumAsked:
			return incoming(interface.getCheckSum, requests.checkSum);
		case CrustaceanCoreEvent::MemberFinished:
			return awaited(data->actors.getResult());
		}
		UNREACHABLE();
	}

	void followLatencyBands() {
		Optional<LatencyBandConfig> const& bands = data->db->get().latencyBandConfig;
		const bool isSame = bands.present() == data->latencyBandConfig.present() &&
		                    (!bands.present() || !(bands.get().readConfig != data->latencyBandConfig.get().readConfig));
		if (!isSame) {
			data->latencyBandConfig = bands;
			data->counters.readLatencyBands.clearBands();
			TraceEvent("LatencyBandReadUpdatingConfig").detail("Present", bands.present());
			for (auto band :
			     bands.present() ? bands.get().readConfig.bands : decltype(bands.get().readConfig.bands)()) {
				data->counters.readLatencyBands.addThreshold(band);
			}
		}
	}

	StorageServer* const data;
	StorageServerInterface interface;
	CrustaceanCoreRequests& requests;
	Future<Void> updated = Void();
	bool isUpdateReceived = false;
	Future<Void> serversChanged = Void();
	Future<Void> trafficDue = Void();
	Future<Void> statisticsDue;
};

extern "C" {
void crustacean_storage_core_drop(CrustaceanStorageCore* self) {
	delete self;
}
void crustacean_storage_core_open(CrustaceanStorageCore* self) {
	self->open();
}
void crustacean_storage_core_count_loop(CrustaceanStorageCore* self) {
	++self->data->counters.loops;
}
void crustacean_storage_core_report_slow_loop(CrustaceanStorageCore* self, double elapsed) {
	TraceEvent(SevWarn, "SlowSSLoopx100", self->data->thisServerID).detail("Elapsed", elapsed);
}
CrustaceanOperation* crustacean_storage_core_occurred(CrustaceanStorageCore* self, CrustaceanCoreEvent event) {
	return self->occurred(event);
}
double crustacean_storage_core_quiet_period(CrustaceanStorageCore*) {
	return CLIENT_KNOBS->NO_RECENT_UPDATES_DURATION;
}
double crustacean_storage_core_last_update(CrustaceanStorageCore* self) {
	return self->data->lastUpdate;
}
void crustacean_storage_core_become_quiet(CrustaceanStorageCore* self) {
	self->data->noRecentUpdates.set(true);
}
void crustacean_storage_core_check_traffic_after(CrustaceanStorageCore* self, double seconds) {
	self->trafficDue = delay(seconds);
}
void crustacean_storage_core_follow_servers(CrustaceanStorageCore* self) {
	CODE_PROBE(self->data->logSystem, "shardServer dbInfo changed");
	self->serversChanged = self->data->db->onChange();
}
uint32_t crustacean_storage_core_recovery(CrustaceanStorageCore* self) {
	return self->data->db->get().recoveryState >= RecoveryState::ACCEPTING_COMMITS;
}
CrustaceanOutcome crustacean_storage_core_connect_logs(CrustaceanStorageCore* self) {
	return attempted([&] {
		StorageServer* data = self->data;
		data->logSystem = ILogSystem::fromServerDBInfo(data->thisServerID, data->db->get());
	});
}
CrustaceanOutcome crustacean_storage_core_read_logs(CrustaceanStorageCore* self) {
	return attempted([&] {
		StorageServer* data = self->data;
		Optional<Version> const& recoveredAt = data->db->get().logSystemConfig.recoveredAt;
		data->poppedAllAfter = recoveredAt.orDefault(data->poppedAllAfter);
		data->logCursor =
		    data->logSystem->peekSingle(data->thisServerID, data->version.get() + 1, data->tag, data->history);
		data->popVersion(data->storageMinRecoverVersion + 1, true);
	});
}
uint32_t crustacean_storage_core_pull(CrustaceanStorageCore* self) {
	return self->isUpdateReceived;
}
void crustacean_storage_core_restart_updates(CrustaceanStorageCore* self) {
	self->updated = Void();
}
void crustacean_storage_core_follow_latency_bands(CrustaceanStorageCore* self) {
	self->followLatencyBands();
}
uint32_t crustacean_storage_core_shard_question(CrustaceanStorageCore* self) {
	return self->requests.shardState.mode != GetShardStateRequest::NO_WAIT;
}
void crustacean_storage_core_answer_shard_state(CrustaceanStorageCore* self) {
	StorageServer* data = self->data;
	if (data->isReadable(self->requests.shardState.keys)) {
		self->requests.shardState.reply.send(GetShardStateReply{ data->version.get(), data->durableVersion.get() });
	} else {
		self->requests.shardState.reply.sendError(wrong_shard_server());
	}
}
void crustacean_storage_core_await_shard(CrustaceanStorageCore* self) {
	self->data->actors.add(getShardStateQ(self->data, self->requests.shardState));
}
CrustaceanOutcome crustacean_storage_core_answer_queue(CrustaceanStorageCore* self) {
	return attempted([&] { getQueuingMetrics(self->data, self->requests.queue); });
}
void crustacean_storage_core_answer_engine(CrustaceanStorageCore* self) {
	self->requests.engine.send(self->data->storage.getKeyValueStoreType());
}
void crustacean_storage_core_finish_pull(CrustaceanStorageCore* self) {
	self->isUpdateReceived = false;
}
uint32_t crustacean_storage_core_logs(CrustaceanStorageCore* self) {
	return self->data->logSystem.isValid();
}
void crustacean_storage_core_update(CrustaceanStorageCore* self) {
	self->updated = update(self->data, &self->isUpdateReceived);
}
void crustacean_storage_core_stop_updates(CrustaceanStorageCore* self) {
	self->updated = Never();
}
void crustacean_storage_core_make_checkpoint(CrustaceanStorageCore* self) {
	self->data->actors.add(getCheckpointQ(self->data, self->requests.checkpoint));
}
void crustacean_storage_core_send_checkpoint(CrustaceanStorageCore* self) {
	self->data->actors.add(fetchCheckpointQ(self->data, self->requests.fetchedCheckpoint));
}
CrustaceanCostReport crustacean_storage_core_cost_report(CrustaceanStorageCore* self) {
	auto const& context = self->data->busiestWriteTagContext;
	return { self->requests.cost.ratekeeperID != context.ratekeeperID,
		     self->requests.cost.postTime,
		     context.lastUpdateTime };
}
void crustacean_storage_core_follow_reporter(CrustaceanStorageCore* self) {
	auto& context = self->data->busiestWriteTagContext;
	TraceEvent("RatekeeperIDChange")
	    .detail("OldID", context.ratekeeperID)
	    .detail("OldLastUpdateTime", context.lastUpdateTime)
	    .detail("NewID", self->requests.cost.ratekeeperID)
	    .detail("LastUpdateTime", self->requests.cost.postTime);
	context.ratekeeperID = self->requests.cost.ratekeeperID;
	context.lastUpdateTime = -1;
}
void crustacean_storage_core_accept_costs(CrustaceanStorageCore* self) {
	UpdateCommitCostRequest const& req = self->requests.cost;
	auto& context = self->data->busiestWriteTagContext;
	context.lastUpdateTime = req.postTime;
	TraceEvent("BusiestWriteTag", self->data->thisServerID)
	    .detail("Elapsed", req.elapsed)
	    .detail("Tag", req.busiestTag)
	    .detail("TagOps", req.opsSum)
	    .detail("TagCost", req.costSum)
	    .detail("TotalCost", req.totalWriteCosts)
	    .detail("Reported", req.reported)
	    .trackLatest(context.busiestWriteTagTrackingKey);
	req.reply.send(Void());
}
void crustacean_storage_core_send_checkpoint_rows(CrustaceanStorageCore* self) {
	self->data->actors.add(fetchCheckpointKeyValuesQ(self->data, self->requests.checkpointRows));
}
CrustaceanCoreAudit crustacean_storage_core_audit(CrustaceanStorageCore* self) {
	AuditStorageRequest const& req = self->requests.audit;
	const bool isValid = req.id.isValid() && req.ddId.isValid() && !req.range.empty();
	switch (isValid ? req.getType() : AuditType::ValidateLocationMetadata) {
	case AuditType::ValidateLocationMetadata:
		return CrustaceanCoreAudit::Invalid;
	case AuditType::ValidateHA:
	case AuditType::ValidateReplica:
		return CrustaceanCoreAudit::Replicas;
	case AuditType::ValidateStorageServerShard:
		return CrustaceanCoreAudit::Shard;
	default:
		return CrustaceanCoreAudit::Unknown;
	}
}
void crustacean_storage_core_refuse_audit(CrustaceanStorageCore* self) {
	AuditStorageRequest const& req = self->requests.audit;
	TraceEvent(g_network->isSimulated() ? SevError : SevWarnAlways, "AuditRequestInvalid")
	    .detail("AuditRange", req.range)
	    .detail("DDId", req.ddId)
	    .detail("AuditId", req.id)
	    .detail("AuditType", req.getType())
	    .detail("AuditRange", req.range);
	req.reply.sendError(audit_storage_cancelled());
}
void crustacean_storage_core_audit_replicas(CrustaceanStorageCore* self) {
	self->data->actors.add(auditStorageShardReplicaQ(self->data, self->requests.audit));
}
void crustacean_storage_core_audit_shard(CrustaceanStorageCore* self) {
	self->data->actors.add(auditStorageServerShardQ(self->data, self->requests.audit));
}
void crustacean_storage_core_refuse_unknown_audit(CrustaceanStorageCore* self) {
	self->requests.audit.reply.sendError(not_implemented());
}
void crustacean_storage_core_publish_statistics(CrustaceanStorageCore* self) {
	updateProcessStats(self->data);
	self->statisticsDue = delay(SERVER_KNOBS->FASTRESTORE_UPDATE_PROCESS_STATS_INTERVAL);
}
void crustacean_storage_core_refuse_hot_shards(CrustaceanStorageCore* self) {
	TraceEvent(SevError, "GetHotShardsHasNotImplemented", self->interface.id());
	self->requests.hotShards.reply.sendError(not_implemented());
}
void crustacean_storage_core_refuse_check_sum(CrustaceanStorageCore* self) {
	TraceEvent(SevError, "GetStorageCheckSumHasNotImplemented", self->interface.id());
	self->requests.checkSum.reply.sendError(not_implemented());
}
void crustacean_storage_core_forget(CrustaceanStorageCore* self, CrustaceanCoreEvent event) {
	self->requests.forget(event);
}
uint64_t crustacean_storage_core_run(CrustaceanStorageCore*, const uint64_t server[2], CrustaceanCompletion);
}

Future<Void> storageServerCore(StorageServer* data,
                               StorageServerInterface const& interface,
                               CrustaceanCoreRequests& requests) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_core_run(new CrustaceanStorageCore(data, interface, requests), server, completion);
	});
}
