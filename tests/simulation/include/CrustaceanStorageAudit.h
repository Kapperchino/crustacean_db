#pragma once
#include "CrustaceanFlow.h"

struct CrustaceanAuditPace {
	double lastWait, totalWait;
};
struct CrustaceanAuditCount {
	int64_t localShards, serverKeys;
};
struct CrustaceanAuditWork {
	uint64_t rounds;
	int64_t keys, bytes;
};
struct CrustaceanAuditHoldings {
	CrustaceanSpan complete;
	int64_t version;
	size_t ranges;
};
struct CrustaceanAuditSpans {
	const CrustaceanSpan* first;
	size_t count;
};
enum class CrustaceanAuditView : uint32_t { Local, ServerKeys, KeyServers };
enum class CrustaceanAuditOddity : uint32_t { AlreadyRunning, LocalVersion, MetadataVersions, NoOverlap };
enum class CrustaceanAuditVerdict : uint32_t {
	Agreeing,
	OutOfRange,
	DifferentKeys,
	DifferentValues,
	MissingLocally,
	MissingRemotely
};

static CrustaceanSpan auditSpan(KeyRangeRef const& range) {
	return { toCrustacean(range.begin), toCrustacean(range.end) };
}
static Severity auditSurprise() {
	return g_network->isSimulated() ? SevError : SevWarnAlways;
}

class CrustaceanInspection : NonCopyable {
public:
	CrustaceanInspection(StorageServer* data, AuditStorageRequest const& req, AuditStorageState res)
	  : data(data), req(req), res(res), tr(std::make_unique<Transaction>()) {}
	virtual ~CrustaceanInspection() = default;

	virtual void reportBegin() = 0;
	virtual void restart() = 0;
	virtual Future<Void> read(KeyRangeRef range) = 0;
	virtual Future<Void> save(bool isCorrupt) = 0;
	virtual void reportPartial(KeyRangeRef claim, CrustaceanAuditPace pace) = 0;
	virtual void reportFailure(Error const& error, StringRef reason, CrustaceanAuditPace pace, double elapsed) = 0;

	void open() {
		reportBegin();
		*tr = Transaction(data->cx);
		rateLimiter = Reference<IRateControl>(new SpeedLimit(SERVER_KNOBS->AUDIT_STORAGE_RATE_PER_SERVER_MAX, 1));
	}
	Future<Void> persist(bool isCorrupt, KeyRangeRef range, const char* invalid) {
		res.range = range;
		res.setPhase(isCorrupt ? AuditPhase::Error : AuditPhase::Complete);
		if (!req.ddId.isValid()) {
			TraceEvent(auditSurprise(), invalid, data->thisServerID);
			throw audit_storage_cancelled();
		}
		res.ddId = req.ddId;
		return save(isCorrupt);
	}

	StorageServer* const data;
	const AuditStorageRequest req;
	AuditStorageState res;
	FlowLock::Releaser holder;
	std::unique_ptr<Transaction> tr;
	Reference<IRateControl> rateLimiter;
};

class CrustaceanShardAudit final : public CrustaceanInspection {
public:
	CrustaceanShardAudit(StorageServer* data, AuditStorageRequest const& req)
	  : CrustaceanInspection(data, req, AuditStorageState(req.id, data->thisServerID, req.getType())) {}

	void reportBegin() override {
		TraceEvent(SevInfo, "SSAuditStorageSsShardBegin", data->thisServerID)
		    .detail("AuditId", req.id)
		    .detail("AuditRange", req.range);
	}
	void restart() override { tr->reset(); }
	Future<Void> read(KeyRangeRef range) override {
		tr->setOption(FDBTransactionOptions::READ_SYSTEM_KEYS);
		tr->setOption(FDBTransactionOptions::LOCK_AWARE);
		reads.clear();
		reads.push_back(store(serverKeys, getThisServerKeysFromServerKeys(data->thisServerID, tr.get(), range)));
		reads.push_back(store(keyServers, getShardMapFromKeyServers(data->thisServerID, tr.get(), range)));
		return waitForAll(reads);
	}
	Future<Void> save(bool isCorrupt) override { return persistAuditStateByServer(data->cx, res); }
	void reportPartial(KeyRangeRef claim, CrustaceanAuditPace pace) override {
		TraceEvent(SevInfo, "SSAuditStorageSsShardPartialDone", data->thisServerID)
		    .suppressFor(10.0)
		    .detail("AuditId", req.id)
		    .detail("AuditRange", req.range)
		    .detail("AuditServer", data->thisServerID)
		    .detail("CompleteRange", res.range)
		    .detail("ClaimRange", KeyRange())
		    .detail("RangeToReadEnd", req.range.end)
		    .detail("LastRateLimiterWaitTime", pace.lastWait)
		    .detail("RateLimiterTotalWaitTime", pace.totalWait);
	}
	void reportFailure(Error const& error, StringRef reason, CrustaceanAuditPace pace, double elapsed) override {
		TraceEvent(SevInfo, "SSAuditStorageSsShardFailed", data->thisServerID)
		    .errorUnsuppressed(error)
		    .detail("AuditId", req.id)
		    .detail("AuditRange", req.range)
		    .detail("AuditServer", data->thisServerID)
		    .detail("Reason", reason.toString())
		    .detail("RateLimiterTotalWaitTime", pace.totalWait)
		    .detail("TotalTime", elapsed);
	}

	KeyRangeRef completeRange(CrustaceanAuditView view) const {
		return view == CrustaceanAuditView::Local        ? KeyRangeRef(asked)
		       : view == CrustaceanAuditView::ServerKeys ? KeyRangeRef(serverKeys.completeRange)
		                                                 : KeyRangeRef(keyServers.completeRange);
	}
	Version readVersion(CrustaceanAuditView view) const {
		return view == CrustaceanAuditView::Local        ? localShards.readAtVersion
		       : view == CrustaceanAuditView::ServerKeys ? serverKeys.readAtVersion
		                                                 : keyServers.readAtVersion;
	}
	std::vector<KeyRange> const& ranges(CrustaceanAuditView view) {
		return view == CrustaceanAuditView::Local        ? localShards.ownRanges
		       : view == CrustaceanAuditView::ServerKeys ? serverKeys.ownRanges
		                                                 : keyServers.rangeOwnershipMap[data->thisServerID];
	}
	void reportError(KeyRangeRef claim,
	                 std::string const& error,
	                 const char* leftName,
	                 std::string const& left,
	                 const char* rightName,
	                 std::string const& right) {
		TraceEvent(SevError, "SSAuditStorageSsShardError", data->thisServerID)
		    .setMaxFieldLength(-1)
		    .setMaxEventLength(-1)
		    .detail("AuditId", req.id)
		    .detail("AuditRange", req.range)
		    .detail("ClaimRange", claim)
		    .detail("ErrorMessage", error)
		    .detail(leftName, left)
		    .detail(rightName, right)
		    .detail("AuditServer", data->thisServerID);
	}

	KeyRange asked;
	AuditGetShardInfoRes localShards;
	AuditGetServerKeysRes serverKeys;
	AuditGetKeyServersRes keyServers;
	std::vector<Future<Void>> reads;
};

class CrustaceanReplicaAudit final : public CrustaceanInspection {
public:
	CrustaceanReplicaAudit(StorageServer* data, AuditStorageRequest const& req)
	  : CrustaceanInspection(data, req, AuditStorageState(req.id, req.getType())) {}

	void reportBegin() override {
		TraceEvent(SevInfo, "SSAuditStorageShardReplicaBegin", data->thisServerID)
		    .detail("AuditID", req.id)
		    .detail("AuditRange", req.range)
		    .detail("AuditType", req.type)
		    .detail("TargetServers", describe(req.targetServers));
	}
	void restart() override {
		servers.clear();
		reads.clear();
		tr->reset();
		tr->setOption(FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE);
		tr->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
		tr->setOption(FDBTransactionOptions::LOCK_AWARE);
	}
	Future<Void> findServers() {
		std::vector<Future<Optional<Value>>> entries;
		for (const UID& id : req.targetServers) {
			if (id != data->thisServerID) {
				entries.push_back(tr->get(serverListKeyFor(id)));
			}
		}
		return store(servers, getAll(entries));
	}
	GetKeyValuesRequest copyOf(KeyRangeRef range) const {
		GetKeyValuesRequest request;
		request.begin = firstGreaterOrEqual(range.begin);
		request.end = firstGreaterOrEqual(range.end);
		request.limit = 1e4;
		request.limitBytes = CLIENT_KNOBS->REPLY_BYTE_LIMIT;
		request.version = version;
		request.tags = TagSet();
		return request;
	}
	Future<Void> read(KeyRangeRef range) override {
		for (const auto& entry : servers) {
			if (!entry.present()) {
				TraceEvent(SevWarn, "SSAuditStorageShardReplicaRemoteServerNotFound", data->thisServerID)
				    .detail("AuditID", req.id)
				    .detail("AuditRange", req.range)
				    .detail("AuditType", req.type);
				throw audit_storage_failed();
			}
			StorageServerInterface server = decodeServerListValue(entry.get());
			reads.push_back(server.getKeyValues.getReplyUnlessFailedFor(copyOf(range), 2, 0));
		}
		GetKeyValuesRequest local = copyOf(range);
		data->actors.add(getKeyValuesQ(data, local));
		reads.push_back(errorOr(local.reply.getFuture()));
		return store(copies, getAll(reads));
	}
	Future<Void> save(bool isCorrupt) override {
		if (!isCorrupt) {
			TraceEvent(SevInfo, "SSAuditStorageShardReplicaProgressPersist", data->thisServerID)
			    .suppressFor(10.0)
			    .detail("AuditId", req.id)
			    .detail("AuditRange", req.range)
			    .detail("AuditServer", data->thisServerID)
			    .detail("Progress", res.toString());
		}
		return persistAuditStateByRange(data->cx, res);
	}
	void reportPartial(KeyRangeRef claim, CrustaceanAuditPace pace) override {
		TraceEvent(SevInfo, "SSAuditStorageShardReplicaPartialDone", data->thisServerID)
		    .suppressFor(10.0)
		    .detail("AuditId", req.id)
		    .detail("AuditRange", req.range)
		    .detail("AuditServer", data->thisServerID)
		    .detail("ReplicaServers", req.targetServers)
		    .detail("ClaimRange", claim)
		    .detail("CompleteRange", res.range)
		    .detail("LastRateLimiterWaitTime", pace.lastWait)
		    .detail("RateLimiterTotalWaitTime", pace.totalWait);
	}
	void reportFailure(Error const& error, StringRef, CrustaceanAuditPace pace, double elapsed) override {
		TraceEvent(SevInfo, "SSAuditStorageShardReplicaFailed", data->thisServerID)
		    .errorUnsuppressed(error)
		    .detail("AuditId", req.id)
		    .detail("AuditRange", req.range)
		    .detail("AuditServer", data->thisServerID)
		    .detail("RateLimiterTotalWaitTime", pace.totalWait)
		    .detail("TotalTime", elapsed);
	}

	Optional<Error> refusal(size_t index) const {
		return copies[index].isError() ? Optional<Error>(copies[index].getError()) : copies[index].get().error;
	}
	void check(size_t index, KeyRangeRef range) const {
		const Optional<Error> error = refusal(index);
		if (error.present()) {
			TraceEvent(SevWarn, "SSAuditStorageShardReplicaGetKeyValuesError", data->thisServerID)
			    .errorUnsuppressed(error.get())
			    .detail("AuditID", req.id)
			    .detail("AuditRange", req.range)
			    .detail("AuditType", req.type)
			    .detail("ReplyIndex", index)
			    .detail("RangeRead", range);
			throw error.get();
		}
	}
	void reportError(std::string const& error, KeyRangeRef claim) const {
		TraceEvent(SevError, "SSAuditStorageShardReplicaError", data->thisServerID)
		    .setMaxFieldLength(-1)
		    .setMaxEventLength(-1)
		    .detail("AuditId", req.id)
		    .detail("AuditRange", req.range)
		    .detail("ErrorMessage", error)
		    .detail("Version", version)
		    .detail("ClaimRange", claim);
	}
	void reportDifference(size_t index,
	                      const StorageServerInterface& server,
	                      size_t row,
	                      CrustaceanAuditVerdict verdict,
	                      KeyRangeRef claim) const {
		auto const& local = copies.back().get().data;
		auto const& remote = copies[index].get().data;
		const auto shown = [](StringRef bytes) { return Traceable<StringRef>::toString(bytes); };
		if (verdict == CrustaceanAuditVerdict::OutOfRange) {
			TraceEvent(SevWarn, "SSAuditStorageShardReplicaKeyOutOfRange", data->thisServerID)
			    .detail("AuditRange", req.range)
			    .detail("RemoteServer", server.toString())
			    .detail("LocalKey", local[row].key)
			    .detail("RemoteKey", remote[row].key);
		}
		if (verdict == CrustaceanAuditVerdict::DifferentKeys) {
			reportError(format("Key Mismatch: local server (%016llx): %s, remote server(%016llx) %s",
			                   data->thisServerID.first(),
			                   shown(local[row].key).c_str(),
			                   server.uniqueID.first(),
			                   shown(remote[row].key).c_str()),
			            claim);
		}
		if (verdict == CrustaceanAuditVerdict::DifferentValues) {
			reportError(format("Value Mismatch for Key %s: local server (%016llx): %s, remote server(%016llx) %s",
			                   shown(local[row].key).c_str(),
			                   data->thisServerID.first(),
			                   shown(local[row].value).c_str(),
			                   server.uniqueID.first(),
			                   shown(remote[row].value).c_str()),
			            claim);
		}
		if (verdict == CrustaceanAuditVerdict::MissingLocally) {
			reportError(format("Missing key(s) form local server (%lld), next key: %s, remote server(%016llx) ",
			                   data->thisServerID.first(),
			                   shown(remote[row].key).c_str(),
			                   server.uniqueID.first()),
			            claim);
		}
		if (verdict == CrustaceanAuditVerdict::MissingRemotely) {
			reportError(format("Missing key(s) form remote server (%lld), next local server(%016llx) key: %s",
			                   server.uniqueID.first(),
			                   data->thisServerID.first(),
			                   shown(local[row].key).c_str()),
			            claim);
		}
	}

	std::vector<Optional<Value>> servers;
	std::vector<Future<ErrorOr<GetKeyValuesReply>>> reads;
	std::vector<ErrorOr<GetKeyValuesReply>> copies;
	Version version;
};

static CrustaceanShardAudit* shardAudit(CrustaceanInspection* self) {
	return static_cast<CrustaceanShardAudit*>(self);
}
static CrustaceanReplicaAudit* replicaAudit(CrustaceanInspection* self) {
	return static_cast<CrustaceanReplicaAudit*>(self);
}

extern "C" {
void crustacean_storage_audit_drop(CrustaceanInspection* self) {
	delete self;
}
CrustaceanSpan crustacean_storage_audit_range(CrustaceanInspection* self) {
	return auditSpan(self->req.range);
}
CrustaceanOperation* crustacean_storage_audit_take_slot(CrustaceanInspection* self) {
	return awaited(self->data->serveAuditStorageParallelismLock.take(TaskPriority::DefaultYield));
}
void crustacean_storage_audit_hold_slot(CrustaceanInspection* self) {
	self->holder = FlowLock::Releaser(self->data->serveAuditStorageParallelismLock);
}
void crustacean_storage_audit_open(CrustaceanInspection* self) {
	self->open();
}
CrustaceanOperation* crustacean_storage_audit_throttle(CrustaceanInspection* self, int64_t bytes) {
	return awaited(self->rateLimiter->getAllowance(bytes));
}
CrustaceanOperation* crustacean_storage_audit_recover(CrustaceanInspection* self, CrustaceanOutcome fault) {
	return awaited(self->tr->onError(toError(fault)));
}
void crustacean_storage_audit_restart(CrustaceanInspection* self) {
	self->restart();
}
CrustaceanOperation* crustacean_storage_audit_read(CrustaceanInspection* self, CrustaceanSpan range) {
	return awaited(guarded([&] { return self->read(toStorageRange(range)); }));
}
CrustaceanOperation* crustacean_storage_audit_persist(CrustaceanInspection* self, uint32_t isCorrupt, CrustaceanSpan range) {
	const bool isShard = self->req.getType() == AuditType::ValidateStorageServerShard;
	return awaited(guarded([&] {
		return self->persist(isCorrupt,
		                     toStorageRange(range),
		                     isShard ? "SSAuditStorageSsShardDDIdInvalid" : "SSAuditStorageShardReplicaDDIdInvalid");
	}));
}
void crustacean_storage_audit_accept(CrustaceanInspection* self) {
	self->req.reply.send(self->res);
}
void crustacean_storage_audit_refuse(CrustaceanInspection* self, int32_t code) {
	self->req.reply.sendError(Error::fromCode(code));
}
void crustacean_storage_audit_report_partial(CrustaceanInspection* self, CrustaceanSpan claim, CrustaceanAuditPace pace) {
	self->reportPartial(toStorageRange(claim), pace);
}
void crustacean_storage_audit_report_failure(CrustaceanInspection* self,
                                             CrustaceanOutcome fault,
                                             CrustaceanKey reason,
                                             CrustaceanAuditPace pace,
                                             double elapsed) {
	self->reportFailure(toError(fault), toRef(reason), pace, elapsed);
}

uint32_t crustacean_storage_shard_audit_is_tracking(CrustaceanInspection* self) {
	return self->data->trackShardAssignmentMinVersion != invalidVersion;
}
void crustacean_storage_shard_audit_start_tracking(CrustaceanInspection* self, int64_t version) {
	self->data->startTrackShardAssignment(version);
}
void crustacean_storage_shard_audit_stop_tracking(CrustaceanInspection* self) {
	self->data->stopTrackShardAssignment();
}
int64_t crustacean_storage_shard_audit_version(CrustaceanInspection* self) {
	return self->data->version.get();
}
CrustaceanOperation* crustacean_storage_shard_audit_caught_up(CrustaceanInspection* self, int64_t version, double seconds) {
	return awaited(timeoutError(self->data->version.whenAtLeast(version), seconds));
}
CrustaceanOutcome crustacean_storage_shard_audit_find_shards(CrustaceanInspection* self, CrustaceanSpan range) {
	return attempted([&] {
		CrustaceanShardAudit* audit = shardAudit(self);
		audit->asked = toStorageRange(range);
		audit->localShards = getThisServerShardInfo(self->data, audit->asked);
	});
}
CrustaceanAuditHoldings crustacean_storage_shard_audit_holdings(CrustaceanInspection* self, CrustaceanAuditView view) {
	CrustaceanShardAudit* audit = shardAudit(self);
	return { auditSpan(audit->completeRange(view)), audit->readVersion(view), audit->ranges(view).size() };
}
CrustaceanSpan crustacean_storage_shard_audit_holding(CrustaceanInspection* self, CrustaceanAuditView view, size_t index) {
	return auditSpan(shardAudit(self)->ranges(view)[index]);
}
int64_t crustacean_storage_shard_audit_read_bytes(CrustaceanInspection* self) {
	return shardAudit(self)->keyServers.readBytes + shardAudit(self)->serverKeys.readBytes;
}
int32_t crustacean_storage_shard_audit_most_rereads(CrustaceanInspection*) {
	return SERVER_KNOBS->AUDIT_RETRY_COUNT_MAX;
}
size_t crustacean_storage_shard_audit_assignments(CrustaceanInspection* self, int64_t since, int64_t until) {
	const size_t count = self->data->getShardAssignmentHistory(since, until).size();
	TraceEvent(SevInfo, "SSAuditStorageSsShardGetHistory", self->data->thisServerID)
	    .detail("AuditId", self->req.id)
	    .detail("AuditRange", self->req.range)
	    .detail("ServerKeyAtVersion", until)
	    .detail("LocalShardInfoAtVersion", since)
	    .detail("ShardAssignmentsCount", count);
	return count;
}
void crustacean_storage_shard_audit_report_oddity(CrustaceanInspection* self, CrustaceanAuditOddity oddity) {
	if (oddity == CrustaceanAuditOddity::AlreadyRunning) {
		TraceEvent(auditSurprise(), "ExistStorageServerShardAuditExit")
		    .detail("NewAuditId", self->req.id)
		    .detail("NewAuditType", self->req.getType());
	} else {
		TraceEvent(auditSurprise(),
		           oddity == CrustaceanAuditOddity::LocalVersion       ? "SSAuditStorageSsShardGRVMismatchError"
		           : oddity == CrustaceanAuditOddity::MetadataVersions ? "SSAuditStorageSsShardKSVersionMismatchError"
		                                                               : "SSAuditStorageSsShardOverlapRangeEmpty",
		           self->data->thisServerID);
	}
}
void crustacean_storage_shard_audit_report_slow(CrustaceanInspection* self, int64_t version) {
	TraceEvent(SevWarn, "SSAuditStorageSsShardWaitSSVersionTooLong", self->data->thisServerID)
	    .detail("ServerKeyReadAtVersion", version)
	    .detail("SSVersion", self->data->version.get());
}
void crustacean_storage_shard_audit_report_read(CrustaceanInspection* self, CrustaceanSpan claim, int64_t version) {
	TraceEvent(SevInfo, "SSAuditStorageSsShardReadDone", self->data->thisServerID)
	    .detail("AuditId", self->req.id)
	    .detail("AuditRange", self->req.range)
	    .detail("ClaimRange", toStorageRange(claim))
	    .detail("ServerKeyAtVersion", version)
	    .detail("ShardInfoAtVersion", self->data->version.get());
}
void crustacean_storage_shard_audit_report_count(CrustaceanInspection* self,
                                                 CrustaceanSpan claim,
                                                 CrustaceanAuditCount current,
                                                 CrustaceanAuditCount total) {
	const KeyRangeRef claimed = toStorageRange(claim);
	TraceEvent(SevInfo, "SSAuditStorageStatisticShardInfo", self->data->thisServerID)
	    .suppressFor(30.0)
	    .detail("AuditType", self->req.getType())
	    .detail("AuditId", self->req.id)
	    .detail("AuditRange", self->req.range)
	    .detail("CurrentValidatedLocalShardsNum", current.localShards)
	    .detail("CurrentValidatedServerKeysNum", current.serverKeys)
	    .detail("CurrentValidatedInclusiveRange", claimed)
	    .detail("CumulatedValidatedLocalShardsNum", total.localShards)
	    .detail("CumulatedValidatedServerKeysNum", total.serverKeys)
	    .detail("CumulatedValidatedInclusiveRange", KeyRangeRef(self->req.range.begin, claimed.end));
}
void crustacean_storage_shard_audit_report_orphans(CrustaceanInspection* self,
                                                   CrustaceanSpan claim,
                                                   CrustaceanAuditSpans spans) {
	std::vector<KeyRange> ranges;
	for (size_t i = 0; i < spans.count; ++i) {
		ranges.push_back(toStorageRange(spans.first[i]));
	}
	TraceEvent(SevError, "SSAuditStorageSsShardError", self->data->thisServerID)
	    .setMaxFieldLength(-1)
	    .setMaxEventLength(-1)
	    .detail("AuditId", self->req.id)
	    .detail("AuditRange", self->req.range)
	    .detail("ClaimRange", toStorageRange(claim))
	    .detail("ErrorMessage",
	            format("ServerKeys shows %zu ranges that not appear on keyServers for Server(%s): ",
	                   ranges.size(),
	                   self->data->thisServerID.toString().c_str()))
	    .detail("MismatchedRangeByLocalView", describe(ranges))
	    .detail("AuditServer", self->data->thisServerID);
}
void crustacean_storage_shard_audit_report_key_servers(CrustaceanInspection* self,
                                                       CrustaceanSpan claim,
                                                       CrustaceanSpan serverKey,
                                                       CrustaceanSpan keyServer) {
	const KeyRange byServerKey = toStorageRange(serverKey), byKeyServer = toStorageRange(keyServer);
	shardAudit(self)->reportError(
	    toStorageRange(claim),
	    format("KeyServers and serverKeys mismatch on Server(%s): ServerKey: %s; KeyServer: %s",
	           self->data->thisServerID.toString().c_str(),
	           byServerKey.toString().c_str(),
	           byKeyServer.toString().c_str()),
	    "MismatchedRangeByKeyServer",
	    Traceable<KeyRangeRef>::toString(byKeyServer),
	    "MismatchedRangeByServerKey",
	    Traceable<KeyRangeRef>::toString(byServerKey));
}
void crustacean_storage_shard_audit_report_local(CrustaceanInspection* self,
                                                 CrustaceanSpan claim,
                                                 CrustaceanSpan serverKey,
                                                 CrustaceanSpan shard) {
	const KeyRange byServerKey = toStorageRange(serverKey), byLocalView = toStorageRange(shard);
	shardAudit(self)->reportError(
	    toStorageRange(claim),
	    format("Storage server shard info mismatch on Server(%s): ServerKey: %s; ServerShardInfo: %s",
	           self->data->thisServerID.toString().c_str(),
	           byServerKey.toString().c_str(),
	           byLocalView.toString().c_str()),
	    "MismatchedRangeByLocalView",
	    Traceable<KeyRangeRef>::toString(byLocalView),
	    "MismatchedRangeByServerKey",
	    Traceable<KeyRangeRef>::toString(byServerKey));
}
void crustacean_storage_shard_audit_report_complete(CrustaceanInspection* self,
                                                    CrustaceanSpan claim,
                                                    CrustaceanAuditCount count,
                                                    CrustaceanAuditPace pace,
                                                    double elapsed) {
	TraceEvent(SevInfo, "SSAuditStorageSsShardComplete", self->data->thisServerID)
	    .detail("AuditId", self->req.id)
	    .detail("AuditRange", self->req.range)
	    .detail("AuditServer", self->data->thisServerID)
	    .detail("ClaimRange", KeyRange())
	    .detail("CompleteRange", self->res.range)
	    .detail("NumValidatedLocalShards", count.localShards)
	    .detail("NumValidatedServerKeys", count.serverKeys)
	    .detail("RateLimiterTotalWaitTime", pace.totalWait)
	    .detail("TotalTime", elapsed);
}
uint64_t crustacean_storage_shard_audit_run(CrustaceanInspection*, const uint64_t server[2], CrustaceanCompletion);

void crustacean_storage_replica_audit_report_round(CrustaceanInspection* self, CrustaceanSpan rest) {
	const KeyRangeRef range = toStorageRange(rest);
	TraceEvent(SevDebug, "SSAuditStorageShardReplicaNewRoundBegin", self->data->thisServerID)
	    .suppressFor(10.0)
	    .detail("AuditID", self->req.id)
	    .detail("AuditRange", self->req.range)
	    .detail("AuditType", self->req.type)
	    .detail("ReadRangeBegin", range.begin)
	    .detail("ReadRangeEnd", range.end);
}
CrustaceanOperation* crustacean_storage_replica_audit_find_servers(CrustaceanInspection* self) {
	return awaited(guarded([&] { return replicaAudit(self)->findServers(); }));
}
CrustaceanOperation* crustacean_storage_replica_audit_choose_version(CrustaceanInspection* self) {
	return awaited(map(self->tr->getReadVersion(), [self](Version version) {
		replicaAudit(self)->version = version;
		return version;
	}));
}
size_t crustacean_storage_replica_audit_remotes(CrustaceanInspection* self) {
	return replicaAudit(self)->servers.size();
}
CrustaceanOutcome crustacean_storage_replica_audit_check(CrustaceanInspection* self, size_t index, CrustaceanSpan rest) {
	return attempted([&] { replicaAudit(self)->check(index, toStorageRange(rest)); });
}
RangeResult* crustacean_storage_replica_audit_copy(CrustaceanInspection* self, size_t index) {
	GetKeyValuesReply const& reply = replicaAudit(self)->copies[index].get();
	return new RangeResult(RangeResultRef(reply.data, reply.more), reply.arena);
}
StorageServerInterface* crustacean_storage_replica_audit_identify(CrustaceanInspection* self, size_t server) {
	return new StorageServerInterface(decodeServerListValue(replicaAudit(self)->servers[server].get()));
}
void crustacean_storage_replica_audit_dismiss(StorageServerInterface* rival) {
	delete rival;
}
int64_t crustacean_storage_replica_audit_copy_bytes(CrustaceanInspection* self, size_t index) {
	return replicaAudit(self)->copies[index].get().data.expectedSize();
}
void crustacean_storage_replica_audit_report_nothing_to_compare(CrustaceanInspection* self) {
	TraceEvent(SevWarn, "SSAuditStorageShardReplicaNothingToCompare", self->data->thisServerID)
	    .detail("AuditID", self->req.id)
	    .detail("AuditRange", self->req.range)
	    .detail("AuditType", self->req.type)
	    .detail("TargetServers", describe(self->req.targetServers));
}
void crustacean_storage_replica_audit_report_difference(CrustaceanInspection* self,
                                                        size_t server,
                                                        const StorageServerInterface* rival,
                                                        size_t row,
                                                        CrustaceanAuditVerdict verdict,
                                                        CrustaceanSpan claim) {
	replicaAudit(self)->reportDifference(server, *rival, row, verdict, toStorageRange(claim));
}
void crustacean_storage_replica_audit_report_statistics(CrustaceanInspection* self,
                                                        CrustaceanSpan claim,
                                                        CrustaceanAuditWork work) {
	const KeyRangeRef claimed = toStorageRange(claim);
	TraceEvent(SevInfo, "SSAuditStorageStatisticValidateReplica", self->data->thisServerID)
	    .suppressFor(30.0)
	    .detail("AuditID", self->req.id)
	    .detail("AuditRange", self->req.range)
	    .detail("AuditType", self->req.type)
	    .detail("AuditServer", self->data->thisServerID)
	    .detail("ReplicaServers", self->req.targetServers)
	    .detail("CheckTimes", work.rounds)
	    .detail("NumValidatedKeys", work.keys)
	    .detail("CurrentValidatedInclusiveRange", claimed)
	    .detail("CumulatedValidatedInclusiveRange", KeyRangeRef(self->req.range.begin, claimed.end));
}
void crustacean_storage_replica_audit_report_errors(CrustaceanInspection* self, size_t errors, CrustaceanSpan claim) {
	TraceEvent(SevError, "SSAuditStorageShardReplicaError", self->data->thisServerID)
	    .setMaxFieldLength(-1)
	    .setMaxEventLength(-1)
	    .detail("AuditId", self->req.id)
	    .detail("AuditRange", self->req.range)
	    .detail("ErrorCount", errors)
	    .detail("Version", replicaAudit(self)->version)
	    .detail("ClaimRange", toStorageRange(claim));
}
void crustacean_storage_replica_audit_report_complete(CrustaceanInspection* self,
                                                      CrustaceanSpan claim,
                                                      CrustaceanAuditWork work,
                                                      CrustaceanAuditPace pace,
                                                      double elapsed) {
	TraceEvent(SevInfo, "SSAuditStorageShardReplicaComplete", self->data->thisServerID)
	    .detail("AuditId", self->req.id)
	    .detail("AuditRange", self->req.range)
	    .detail("AuditServer", self->data->thisServerID)
	    .detail("ReplicaServers", self->req.targetServers)
	    .detail("ClaimRange", toStorageRange(claim))
	    .detail("CompleteRange", self->res.range)
	    .detail("CheckTimes", work.rounds)
	    .detail("NumValidatedKeys", work.keys)
	    .detail("ValidatedBytes", work.bytes)
	    .detail("RateLimiterTotalWaitTime", pace.totalWait)
	    .detail("TotalTime", elapsed);
}
uint64_t crustacean_storage_replica_audit_run(CrustaceanInspection*, const uint64_t server[2], CrustaceanCompletion);
}

static Future<Void> auditStorageServerShardQ(StorageServer* data, AuditStorageRequest req) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_shard_audit_run(new CrustaceanShardAudit(data, req), server, completion);
	});
}
static Future<Void> auditStorageShardReplicaQ(StorageServer* data, AuditStorageRequest req) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_replica_audit_run(new CrustaceanReplicaAudit(data, req), server, completion);
	});
}
