#include "CrustaceanSequencer.h"
#include "fdbclient/Knobs.h"
#include "fdbrpc/sim_validation.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

struct CrustaceanVersionRequest {
	uint64_t proxy[2];
	uint64_t number, processed;
};
struct CrustaceanMove {
	CrustaceanSpan range;
	int32_t destination;
};
struct CrustaceanVersionReply {
	uint64_t number;
	int64_t previous, version, changesVersion;
	const CrustaceanMove* moves;
	size_t count;
};
struct CrustaceanLive {
	int64_t version, knownCommitted;
	int32_t locked;
	int32_t hasMetadataVersion;
	CrustaceanKey metadataVersion;
};
struct CrustaceanReport {
	CrustaceanLive live;
	int32_t ordered;
	int64_t previous;
};
struct CrustaceanSequencerRecovery {
	int64_t firstVersion, lastEpochEnd, epoch;
	int32_t hasEpoch;
	int32_t primaryLocality;
	size_t proxies, resolvers;
};
struct CrustaceanSplitRequest {
	CrustaceanSpan range;
	int64_t amount;
	int32_t front;
};
struct CrustaceanSequencerSplit {
	CrustaceanKey key;
	int64_t used;
};
enum class CrustaceanMasterMetric : uint32_t {
	AssignmentRequest,
	SnapshotRequest,
	Report,
	PromptReport,
	DelayedReport
};

namespace {

CrustaceanLive toLive(Version version, Version knownCommitted, bool locked, const Optional<Value>& metadataVersion) {
	return { version,
		     knownCommitted,
		     locked,
		     metadataVersion.present(),
		     metadataVersion.present() ? toCrustacean(metadataVersion.get()) : CrustaceanKey{ nullptr, 0 } };
}

struct VersionCall final : CrustaceanRequestCall<GetCommitVersionRequest> {
	VersionCall(GetCommitVersionRequest&& request, const CrustaceanMaster*)
	  : CrustaceanRequestCall(std::move(request)), span("M:getVersion"_loc, this->request.spanContext) {}

	Span span;
};

struct LiveCall final : CrustaceanRequestCall<GetRawCommittedVersionRequest> {
	LiveCall(GetRawCommittedVersionRequest&& request, CrustaceanMaster* master)
	  : CrustaceanRequestCall(std::move(request)), master(master) {
		if (this->request.debugID.present()) {
			g_traceBatch.addEvent("TransactionDebug",
			                      this->request.debugID.get().first(),
			                      "MasterServer.serveLiveCommittedVersion.GetRawCommittedVersion");
		}
	}

	CrustaceanMaster* master;
};

struct ReportCall final : CrustaceanRequestCall<ReportRawCommittedVersionRequest> {
	ReportCall(ReportRawCommittedVersionRequest&& request, CrustaceanMaster* master)
	  : CrustaceanRequestCall(std::move(request)), master(master) {}

	CrustaceanMaster* master;
};

struct RecoveryCall final : CrustaceanRequestCall<UpdateRecoveryDataRequest> {
	RecoveryCall(UpdateRecoveryDataRequest&& request, CrustaceanMaster* master)
	  : CrustaceanRequestCall(std::move(request)), master(master) {}

	CrustaceanMaster* master;
};

template <class Call>
Call& as(CrustaceanCall* call) {
	return *static_cast<Call*>(call);
}

std::unique_ptr<LatencySample> sampled(const char* name, UID id) {
	return SERVER_KNOBS->ENABLE_VERSION_VECTOR
	           ? std::make_unique<LatencySample>(name,
	                                             id,
	                                             SERVER_KNOBS->LATENCY_METRICS_LOGGING_INTERVAL,
	                                             SERVER_KNOBS->LATENCY_SKETCH_ACCURACY)
	           : nullptr;
}

KeyRef resolvedKeysEnd() {
	return SERVER_KNOBS->PROXY_USE_RESOLVER_PRIVATE_MUTATIONS ? normalKeys.end : allKeys.end;
}

} // namespace

inline uint64_t encode(const ResolutionSplitReply& split) {
	return reinterpret_cast<uint64_t>(new ResolutionSplitReply(split));
}

CrustaceanMaster::CrustaceanMaster(Reference<AsyncVar<ServerDBInfo> const> const& dbInfo,
                                   MasterInterface const& myInterface,
                                   ServerCoordinators const& coordinators,
                                   ClusterControllerFullInterface const& clusterController,
                                   Standalone<StringRef> const& dbId,
                                   PromiseStream<Future<Void>> addActor,
                                   bool forceRecovery)
  : dbgid(myInterface.id()), myInterface(myInterface), locality(tagLocalityInvalid), cc("Master", dbgid.toString()),
    getCommitVersionRequests("GetCommitVersionRequests", cc),
    getLiveCommittedVersionRequests("GetLiveCommittedVersionRequests", cc),
    reportLiveCommittedVersionRequests("ReportLiveCommittedVersionRequests", cc),
    versionVectorTagUpdates(sampled("VersionVectorTagUpdates", dbgid)),
    waitForPrevCommitRequests("WaitForPrevCommitRequests", cc),
    nonWaitForPrevCommitRequests("NonWaitForPrevCommitRequests", cc),
    versionVectorSizeOnCVReply(sampled("VersionVectorSizeOnCVReply", dbgid)),
    waitForPrevLatencies(sampled("WaitForPrevLatencies", dbgid)),
    logger(cc.traceCounters("MasterMetrics", dbgid, SERVER_KNOBS->WORKER_LOGGING_INTERVAL, "MasterMetrics")),
    sequencer(crustacean_sequencer_create(this,
                                          { { dbgid.first(), dbgid.second() },
                                            { SERVER_KNOBS->VERSIONS_PER_SECOND,
                                              SERVER_KNOBS->MAX_READ_TRANSACTION_LIFE_VERSIONS,
                                              SERVER_KNOBS->MAX_VERSION_RATE_MODIFIER,
                                              SERVER_KNOBS->MAX_VERSION_RATE_OFFSET },
                                            SERVER_KNOBS->MIN_BALANCE_TIME,
                                            SERVER_KNOBS->MIN_BALANCE_DIFFERENCE,
                                            toCrustacean(resolvedKeysEnd()) })) {
	if (forceRecovery && !myInterface.locality.dcId().present()) {
		TraceEvent(SevError, "ForcedRecoveryRequiresDcID").log();
	}
	balancer = CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_sequencer_balance(sequencer, completion); });
}

CrustaceanMaster::~CrustaceanMaster() {
	balancer.cancel();
	crustacean_sequencer_destroy(sequencer);
}

Future<Void> CrustaceanMaster::provideVersions() const {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_sequencer_assign(
		    sequencer, toInbox<VersionCall>(myInterface.getCommitVersion.getFuture(), this), completion);
	});
}

Future<Void> CrustaceanMaster::serveLiveCommittedVersion() {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_sequencer_track(sequencer,
		                                  toInbox<LiveCall>(myInterface.getLiveCommittedVersion.getFuture(), this),
		                                  toInbox<ReportCall>(myInterface.reportLiveCommittedVersion.getFuture(), this),
		                                  completion);
	});
}

Future<Void> CrustaceanMaster::updateRecoveryData() {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_sequencer_recover(
		    sequencer, toInbox<RecoveryCall>(myInterface.updateRecoveryData.getFuture(), this), completion);
	});
}

extern "C" {

void crustacean_master_count(CrustaceanMaster* master, CrustaceanMasterMetric metric, double seconds) {
	switch (metric) {
	case CrustaceanMasterMetric::AssignmentRequest:
		++master->getCommitVersionRequests;
		break;
	case CrustaceanMasterMetric::SnapshotRequest:
		++master->getLiveCommittedVersionRequests;
		break;
	case CrustaceanMasterMetric::Report:
		++master->reportLiveCommittedVersionRequests;
		break;
	case CrustaceanMasterMetric::PromptReport:
		++master->nonWaitForPrevCommitRequests;
		break;
	case CrustaceanMasterMetric::DelayedReport:
		master->waitForPrevLatencies->addMeasurement(seconds);
		++master->waitForPrevCommitRequests;
		break;
	}
}

CrustaceanVersionRequest crustacean_version_request(CrustaceanCall* call) {
	const GetCommitVersionRequest& request = as<VersionCall>(call).request;
	return { { request.requestingProxy.first(), request.requestingProxy.second() },
		     request.requestNum,
		     request.mostRecentProcessedRequestNum };
}
void crustacean_version_reply(CrustaceanCall* call, CrustaceanVersionReply answer) {
	GetCommitVersionReply reply(answer.version, answer.previous, answer.number);
	reply.resolverChangesVersion = answer.changesVersion;
	for (size_t i = 0; i < answer.count; i++) {
		const CrustaceanMove& move = answer.moves[i];
		reply.resolverChanges.push_back_deep(
		    reply.resolverChanges.arena(),
		    ResolverMoveRef(KeyRangeRef(toRef(move.range.begin), toRef(move.range.end)), move.destination));
	}
	as<VersionCall>(call).request.reply.send(reply);
}

void crustacean_live_reply(CrustaceanCall* call, CrustaceanLive live) {
	LiveCall& asked = as<LiveCall>(call);
	GetRawCommittedVersionReply reply;
	reply.version = live.version;
	reply.locked = live.locked;
	if (live.hasMetadataVersion) {
		reply.metadataVersion = Value(toRef(live.metadataVersion));
	}
	reply.minKnownCommittedVersion = live.knownCommitted;
	if (SERVER_KNOBS->ENABLE_VERSION_VECTOR) {
		asked.master->ssVersionVector.getDelta(asked.request.maxVersion, reply.ssVersionVectorDelta);
		asked.master->versionVectorSizeOnCVReply->addMeasurement(reply.ssVersionVectorDelta.size());
	}
	asked.request.reply.send(reply);
}

CrustaceanReport crustacean_report_view(CrustaceanCall* call) {
	const ReportRawCommittedVersionRequest& request = as<ReportCall>(call).request;
	return { toLive(request.version, request.minKnownCommittedVersion, request.locked, request.metadataVersion),
		     SERVER_KNOBS->ENABLE_VERSION_VECTOR && request.prevVersion.present(),
		     request.prevVersion.orDefault(invalidVersion) };
}
void crustacean_report_supersede(CrustaceanCall* call, int64_t superseded) {
	const ReportRawCommittedVersionRequest& request = as<ReportCall>(call).request;
	CrustaceanMaster* master = as<ReportCall>(call).master;
	if (SERVER_KNOBS->ENABLE_VERSION_VECTOR && request.writtenTags.present()) {
		int8_t primaryLocality =
		    SERVER_KNOBS->ENABLE_VERSION_VECTOR_HA_OPTIMIZATION ? master->locality : tagLocalityInvalid;
		master->ssVersionVector.setVersion(request.writtenTags.get(), request.version, primaryLocality);
		master->versionVectorTagUpdates->addMeasurement(request.writtenTags.get().size());
	}
	debug_advanceVersionTimestamp(superseded, now() + CLIENT_KNOBS->MAX_VERSION_CACHE_LAG);
	debug_advanceVersionTimestamp(request.version, std::numeric_limits<double>::max());
}
void crustacean_report_reply(CrustaceanCall* call) {
	as<ReportCall>(call).request.reply.send(Void());
}

CrustaceanSequencerRecovery crustacean_recovery_view(CrustaceanCall* call) {
	const UpdateRecoveryDataRequest& request = as<RecoveryCall>(call).request;
	return { request.recoveryTransactionVersion,
		     request.lastEpochEnd,
		     request.versionEpoch.orDefault(0),
		     request.versionEpoch.present(),
		     request.primaryLocality,
		     request.commitProxies.size(),
		     request.resolvers.size() };
}
void crustacean_recovery_proxy(CrustaceanCall* call, size_t index, uint64_t* id) {
	UID proxy = as<RecoveryCall>(call).request.commitProxies[index].id();
	id[0] = proxy.first();
	id[1] = proxy.second();
}
ResolverInterface* crustacean_recovery_resolver(CrustaceanCall* call, size_t index) {
	return new ResolverInterface(as<RecoveryCall>(call).request.resolvers[index]);
}
void crustacean_recovery_reply(CrustaceanCall* call) {
	RecoveryCall& asked = as<RecoveryCall>(call);
	asked.master->commitProxies = asked.request.commitProxies;
	asked.master->locality = asked.request.primaryLocality;
	asked.request.reply.send(Void());
}

void crustacean_resolver_drop(ResolverInterface* resolver) {
	delete resolver;
}
CrustaceanOperation* crustacean_resolver_load(ResolverInterface* resolver) {
	return toOperation(map(brokenPromiseToNever(resolver->metrics.getReply(ResolutionMetricsRequest(),
	                                                                       TaskPriority::ResolutionMetrics)),
	                       [](const ResolutionMetricsReply& reply) { return reply.value; }));
}
CrustaceanOperation* crustacean_resolver_split(ResolverInterface* resolver, CrustaceanSplitRequest split) {
	ResolutionSplitRequest request;
	request.front = split.front;
	request.offset = split.amount;
	request.range = KeyRangeRef(toRef(split.range.begin), toRef(split.range.end));
	return toOperation(brokenPromiseToNever(resolver->split.getReply(request, TaskPriority::ResolutionMetrics)));
}
CrustaceanSequencerSplit crustacean_split_view(const ResolutionSplitReply* split) {
	return { toCrustacean(split->key), split->used };
}
void crustacean_split_drop(ResolutionSplitReply* split) {
	delete split;
}
}
