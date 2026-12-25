#include "CrustaceanOldLog.h"

CrustaceanLogOptions crustaceanOldLogOptions(CrustaceanOldRelease release,
                                             UID id,
                                             IKeyValueStore* store,
                                             IDiskQueue* queue,
                                             CrustaceanFacility* facility) {
	CrustaceanLogOptions options = crustaceanLogOptions(id, store, queue, facility);
	options.tuning.emptyPeekInterval = -1.0;
	options.tuning.longestPull = std::numeric_limits<double>::infinity();
	options.tuning.versionVector = 0;
	if (release == CrustaceanOldRelease::SixZero) {
		options.tuning.spillBytes = SERVER_KNOBS->UPDATE_STORAGE_BYTE_LIMIT;
		options.tuning.popTracing = 0;
	}
	return options;
}

CrustaceanOldServer::CrustaceanOldServer(CrustaceanOldRelease release,
                                         UID dbgid,
                                         UID workerID,
                                         IKeyValueStore* persistentData,
                                         IDiskQueue* persistentQueue,
                                         Reference<AsyncVar<ServerDBInfo> const> dbInfo,
                                         Reference<AsyncVar<bool>> degraded,
                                         std::string folder)
  : release(release), dbgid(dbgid), workerID(workerID), persistentData(persistentData), rawPersistentQueue(persistentQueue),
    persistentQueue(persistentQueue), dbInfo(dbInfo),
    log(crustacean_old_log_open(
        release,
        crustaceanOldLogOptions(release, dbgid, persistentData, persistentQueue, this))),
    instanceID(deterministicRandom()->randomUniqueID().first()), bytesInput(crustacean_log_bytes(log)->input),
    bytesDurable(crustacean_log_bytes(log)->durable), targetVolatileBytes(*crustacean_log_volatile_bytes(log)),
    overheadBytesInput(crustacean_log_overhead(log)->input),
    overheadBytesDurable(crustacean_log_overhead(log)->durable),
    activePeekStreams(*crustacean_log_peek_streams(log)), dataFolder(folder), degraded(degraded) {
	cx = openDBOnServer(dbInfo, TaskPriority::DefaultEndpoint, LockAware::True);
}

CrustaceanOldServer::~CrustaceanOldServer() {
	crustacean_log_close(log);
}

void CrustaceanOldServer::enroll(UID id, Reference<CrustaceanOldGeneration> generation) {
	id_data[id] = generation;
	crustacean_log_enroll(log, generation->generation);
}

void CrustaceanOldServer::appendToPopOrder(UID id) {
	crustacean_log_append_to_pop(log, id_data[id]->generation);
}

void CrustaceanOldServer::appendToSpillOrder(UID id) {
	crustacean_log_append_to_spill(log, id_data[id]->generation);
}

void CrustaceanOldServer::terminate() {
	crustacean_log_terminate(log);
	terminated.send(Void());
}

bool CrustaceanOldServer::holdsPops(UID snapshot) const {
	std::string owner = snapshot.toString();
	return crustacean_old_log_holds_pops(log, toCrustacean(owner)) == CrustaceanAdmission::Granted;
}

size_t CrustaceanOldServer::remove(Reference<CrustaceanOldGeneration> removed) {
	switch (release) {
	case CrustaceanOldRelease::SixZero:
		TraceEvent("TLogRemoved", removed->logId)
		    .detail("Input", removed->bytesInput.getValue())
		    .detail("Durable", removed->bytesDurable.getValue());
		crustacean_generation_retire(removed->generation);
		break;
	case CrustaceanOldRelease::SixTwo:
		crustacean_generation_depart(removed->generation);
		break;
	}
	removed->addActor = PromiseStream<Future<Void>>();
	id_data.erase(removed->logId);
	return crustacean_old_log_remove(log, removed->generation);
}

void CrustaceanOldServer::stopAll(UID recruited) {
	for (auto& [id, running] : id_data) {
		if (!running->stopped) {
			TraceEvent stopping("TLogStoppedByNewRecruitment", dbgid);
			if (release == CrustaceanOldRelease::SixTwo) {
				stopping.detail("LogId", running->logId);
			}
			stopping.detail("StoppedId", id.toString())
			    .detail("RecruitedId", recruited)
			    .detail("EndEpoch", running->logSystem->get().getPtr() != 0);
			if (!running->isPrimary && running->logSystem->get()) {
				running->removed = running->removed && running->logSystem->get()->endEpoch();
			}
			if (running->committingQueue.canBeSet()) {
				running->committingQueue.sendError(worker_removed());
			}
		}
		running->retire();
	}
}

CrustaceanOldGeneration::CrustaceanOldGeneration(CrustaceanOldServer* tLogData,
                                                 TLogInterface interf,
                                                 Tag remoteTag,
                                                 bool isPrimary,
                                                 int logRouterTags,
                                                 int txsTags,
                                                 UID recruitmentID,
                                                 ProtocolVersion protocolVersion,
                                                 TLogSpillType spillType,
                                                 std::vector<Tag> tags,
                                                 std::string context)
  : generation(crustacean_generation_open(tLogData->log,
                                          this,
                                          { { interf.id().first(), interf.id().second() },
                                            logRouterTags,
                                            txsTags,
                                            { crustaceanTags(tags).data(), tags.size() },
                                            spillType == TLogSpillType::REFERENCE,
                                            protocolVersion.versionWithFlags() })),
    stopped(crustacean_generation_stopped(generation)),
    initialized(crustacean_generation_marks(generation)->initialized),
    recoveryCount(crustacean_generation_marks(generation)->recoveryCount),
    persistentDataVersion(crustacean_generation_marks(generation)->spilled),
    persistentDataDurableVersion(crustacean_generation_marks(generation)->durablySpilled),
    version(crustacean_generation_version(generation)),
    queueCommittedVersion(crustacean_generation_queue_committed(generation)),
    knownCommittedVersion(crustacean_generation_marks(generation)->knownCommitted),
    durableKnownCommittedVersion(crustacean_generation_marks(generation)->durableKnownCommitted),
    queuePoppedVersion(crustacean_generation_marks(generation)->queuePopped),
    minPoppedTagVersion(crustacean_generation_marks(generation)->leastPopped),
    cc("TLog", interf.id().toString()),
    bytesInput("BytesInput", cc), bytesDurable("BytesDurable", cc),
    logId(interf.id()), protocolVersion(protocolVersion), tLogData(tLogData),
    recoveryComplete(crustacean_generation_recovered(generation)),
    committingQueue(crustacean_generation_committing(generation)),
    unrecoveredBefore(crustacean_generation_marks(generation)->unrecoveredBefore),
    recoveredAt(crustacean_generation_marks(generation)->recoveredAt),
    logSystem(new AsyncVar<Reference<ILogSystem>>()), remoteTag(remoteTag), isPrimary(isPrimary),
    logRouterTags(logRouterTags), logRouterPoppedVersion(0), logRouterPopToVersion(0),
    locality(crustacean_generation_marks(generation)->locality), recruitmentID(recruitmentID),
    terminated(tLogData->terminated.getFuture()) {
	crustacean_generation_marks(generation)->recoveryTransaction = 0;
	startRole(Role::TRANSACTION_LOG,
	          interf.id(),
	          tLogData->workerID,
	          { { "SharedTLog", tLogData->dbgid.shortString() } },
	          context);
	addActor.send(traceRole(Role::TRANSACTION_LOG, interf.id()));

	persistentDataVersionMetric.init("TLog.PersistentDataVersion"_sr, cc.getId());
	persistentDataDurableVersionMetric.init("TLog.PersistentDataDurableVersion"_sr, cc.getId());
	versionMetric.init("TLog.Version"_sr, cc.getId());
	queueCommittedVersionMetric.init("TLog.QueueCommittedVersion"_sr, cc.getId());

	specialCounter(cc, "Version", [this]() { return version.get(); });
	specialCounter(cc, "QueueCommittedVersion", [this]() { return queueCommittedVersion.get(); });
	specialCounter(cc, "PersistentDataVersion", [this]() { return persistentDataVersion; });
	specialCounter(cc, "PersistentDataDurableVersion", [this]() { return persistentDataDurableVersion; });
	specialCounter(cc, "KnownCommittedVersion", [this]() { return knownCommittedVersion; });
	if (tLogData->release == CrustaceanOldRelease::SixTwo) {
		countReferences();
	} else {
		specialCounter(cc, "QueuePoppedVersion", [this]() { return persistentDataDurableVersion; });
	}
	specialCounter(cc, "SharedBytesInput", [tLogData]() { return tLogData->bytesInput; });
	specialCounter(cc, "SharedBytesDurable", [tLogData]() { return tLogData->bytesDurable; });
	specialCounter(cc, "SharedOverheadBytesInput", [tLogData]() { return tLogData->overheadBytesInput; });
	specialCounter(cc, "SharedOverheadBytesDurable", [tLogData]() { return tLogData->overheadBytesDurable; });
	if (tLogData->release == CrustaceanOldRelease::SixTwo) {
		specialCounter(cc, "PeekMemoryReserved", [tLogData]() { return crustacean_log_peek_memory(tLogData->log); });
		specialCounter(
		    cc, "PeekMemoryRequestsStalled", [tLogData]() { return crustacean_log_stalled_peeks(tLogData->log); });
	}
	specialCounter(cc, "ActivePeekStreams", [tLogData]() { return tLogData->activePeekStreams; });
}

void CrustaceanOldGeneration::countReferences() {
	specialCounter(cc, "QueuePoppedVersion", [this]() { return queuePoppedVersion; });
	specialCounter(cc, "MinPoppedTagVersion", [this]() { return minPoppedTagVersion; });
	specialCounter(
	    cc, "MinPoppedTagLocality", [this]() { return crustacean_generation_least_popped_tag(generation).locality; });
	specialCounter(cc, "MinPoppedTagId", [this]() { return crustacean_generation_least_popped_tag(generation).id; });
}

void CrustaceanOldGeneration::count(CrustaceanMeter meter, int64_t amount) {
	switch (meter) {
	case CrustaceanMeter::BytesInput:
		bytesInput += amount;
		break;
	case CrustaceanMeter::BytesDurable:
		bytesDurable += amount;
		break;
	default:
		break;
	}
}

VersionMetricHandle& CrustaceanOldGeneration::metric(CrustaceanMilestone milestone) {
	switch (milestone) {
	case CrustaceanMilestone::Spilled:
		return persistentDataVersionMetric;
	case CrustaceanMilestone::DurablySpilled:
		return persistentDataDurableVersionMetric;
	case CrustaceanMilestone::Version:
		return versionMetric;
	case CrustaceanMilestone::QueueCommitted:
		return queueCommittedVersionMetric;
	}
	UNREACHABLE();
}

void CrustaceanOldGeneration::popRouters(Version version, Version knownCommitted) {
	if (logSystem->get() && (!isPrimary || logRouterPoppedVersion < logRouterPopToVersion)) {
		logRouterPoppedVersion = version;
		logSystem->get()->pop(version, remoteTag, knownCommitted, locality);
	}
}

void CrustaceanOldGeneration::inherit(const InitializeTLogRequest& req) {
	std::vector<CrustaceanLogTag> tags = crustaceanTags(req.allTags);
	crustacean_generation_inherit(generation,
	                              { req.startVersion, req.recoverAt, { tags.data(), tags.size() }, { nullptr, 0 } });
}

void CrustaceanOldGeneration::retire() {
	crustacean_generation_retire(generation);
	stopCommit.trigger();
	crustacean_generation_interrupt_commits(generation);
}

Future<Void> CrustaceanOldGeneration::lock(ReplyPromise<TLogLockResult> reply) {
	return map(crustaceanRun<Version>(crustacean_generation_lock, generation),
	           [reply, self = Reference<CrustaceanOldGeneration>::addRef(this)](Version stopVersion) {
		           TLogLockResult result;
		           result.end = stopVersion;
		           result.knownCommittedVersion = self->knownCommittedVersion;
		           reply.send(result);
		           return Void();
	           });
}

Future<Void> CrustaceanOldGeneration::pop(const TLogPopRequest& req) {
	return map(crustaceanRun<Void>(crustacean_old_generation_pop, generation, CrustaceanLogTag(req.tag), req.to),
	           [reply = req.reply](Void) {
		           reply.send(Void());
		           return Void();
	           });
}

Future<Void> CrustaceanOldGeneration::openPops(const TLogEnablePopRequest& req) {
	std::string owner = req.snapUID.toString();
	return map(crustaceanRun<int64_t>(crustacean_old_generation_open_pops, generation, toCrustacean(owner)),
	           [reply = req.reply](int64_t admission) {
		           if (CrustaceanAdmission(admission) == CrustaceanAdmission::Granted) {
			           reply.send(Void());
		           } else {
			           reply.sendError(operation_failed());
		           }
		           return Void();
	           });
}

bool CrustaceanOldGeneration::closePops(UID snapshot) {
	std::string owner = snapshot.toString();
	return crustacean_generation_close_pops(generation, toCrustacean(owner)) == CrustaceanAdmission::Granted;
}

Future<Void> CrustaceanOldGeneration::pull(std::vector<Tag> tags,
                                           Version begin,
                                           Optional<Version> end,
                                           bool poppedIsKnownCommitted,
                                           CrustaceanFetching fetching) {
	return crustaceanRun<Void>(crustacean_generation_pull,
	                           generation,
	                           new CrustaceanSource(logSystem, logId, tags, fetching),
	                           begin,
	                           end.orDefault(invalidVersion),
	                           poppedIsKnownCommitted);
}

class CrustaceanOldCommitter final : public CrustaceanCommitter {
public:
	CrustaceanOldCommitter(const TLogCommitRequest& req, PromiseStream<Void> warnings) : req(req), warnings(warnings) {
		if (req.debugID.present()) {
			debugID = nondeterministicRandom()->randomUniqueID();
			g_traceBatch.addAttach("CommitAttachID", req.debugID.get().first(), debugID.get().first());
		}
		record("TLog.tLogCommit.BeforeWaitForVersion");
	}

	StringRef messages() const override { return req.messages; }
	void witness(CrustaceanMoment moment) override {
		switch (moment) {
		case CrustaceanMoment::Applying:
			return record("TLog.tLogCommit.Before");
		case CrustaceanMoment::Applied:
			return record("TLog.tLogCommit.AfterTLogCommit");
		case CrustaceanMoment::Slow:
			return warnings.send(Void());
		case CrustaceanMoment::Dequeued:
		case CrustaceanMoment::Durable:
			return;
		}
	}
	void answer(Version knownCommitted, CrustaceanNovelty) override {
		record("TLog.tLogCommit.After");
		req.reply.send(knownCommitted);
	}
	void refuse(const Error& error) override { req.reply.sendError(error); }

private:
	void record(const char* location) {
		if (debugID.present()) {
			g_traceBatch.addEvent("CommitDebug", debugID.get().first(), location);
		}
	}

	const TLogCommitRequest req;
	PromiseStream<Void> warnings;
	Optional<UID> debugID;
};

Future<Void> CrustaceanOldGeneration::commit(const TLogCommitRequest& req, PromiseStream<Void> warnings) {
	CrustaceanSubmission submission{
		req.prevVersion, req.version, req.knownCommittedVersion, req.minKnownCommittedVersion
	};
	return crustaceanRun<Void>(crustacean_generation_commit,
	                           generation,
	                           submission,
	                           static_cast<CrustaceanCommitter*>(new CrustaceanOldCommitter(req, warnings)));
}

class CrustaceanOldStreamer final : public CrustaceanPeekReceiver {
public:
	explicit CrustaceanOldStreamer(ReplyPromiseStream<TLogPeekStreamReply> reply) : reply(reply) {}
	Future<Void> ready() override { return reply.onReady(); }
	void send(const TLogPeekReply& found) override { reply.send(TLogPeekStreamReply(found)); }
	void end(const Error& error) override { reply.sendError(error); }
	NetworkAddress peer() const override { return reply.getEndpoint().getPrimaryAddress(); }

private:
	ReplyPromiseStream<TLogPeekStreamReply> reply;
};

Future<Void> CrustaceanOldGeneration::stream(TLogPeekStreamRequest req) {
	req.reply.setByteLimit(std::min(SERVER_KNOBS->MAXIMUM_PEEK_BYTES, req.limitBytes));
	CrustaceanLogPeek peek{ req.tag, req.begin, req.returnIfBlocked, false, { 0, 0 }, -1 };
	return crustaceanRun<Void>(crustacean_generation_stream_peeks,
	                           generation,
	                           peek,
	                           static_cast<CrustaceanPeekReceiver*>(new CrustaceanOldStreamer(req.reply)));
}
