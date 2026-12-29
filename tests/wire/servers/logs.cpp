#include "fdbserver/BackupInterface.h"
#include "fdbserver/LogSystemConfig.h"
#include "fdbserver/TLogInterface.h"

#include "../harness.h"
#include "areas.h"
#include "values.h"

namespace {

TLogPeekReply peeked(int size) {
	TLogPeekReply reply;
	reply.messages = StringRef(reply.arena, "messages"_sr);
	reply.end = 1;
	reply.popped = maybe(size, Version(2));
	reply.maxKnownVersion = 3;
	reply.minKnownCommittedVersion = 4;
	reply.begin = maybe(size, Version(5));
	reply.onlySpilled = true;
	return reply;
}

}

void logs() {
	each("tlog", sample::tlog);
	TLogInterface log = reload(sample::tlog(1));
	answer("tlog_endpoints",
	       std::vector<Endpoint>{ log.popMessages.getEndpoint(),
	                              log.commit.getEndpoint(),
	                              log.lock.getEndpoint(),
	                              log.getQueuingMetrics.getEndpoint(),
	                              log.confirmRunning.getEndpoint(),
	                              log.waitFailure.getEndpoint(),
	                              log.recoveryFinished.getEndpoint(),
	                              log.disablePopRequest.getEndpoint(),
	                              log.enablePopRequest.getEndpoint(),
	                              log.snapRequest.getEndpoint(),
	                              log.peekStreamMessages.getEndpoint(),
	                              log.trackRecovery.getEndpoint(),
	                              log.setClusterRecoveryVersion.getEndpoint() });

	visit("wait_failure", reply<Void>(6));
	visit("lock", reply<TLogLockResult>(7));
	each_answer("locked", [](int size) {
		TLogLockResult result;
		result.end = 8;
		result.knownCommittedVersion = 9;
		for (int index = 0; index < size; ++index) {
			result.unknownCommittedVersionTuples.push_back({ 10 + index, -11 - index });
			result.unknownCommittedVersions.push_back(UnknownCommittedVersions(
			    12 + index, 13 + index, many(index, [](int log) { return uint16_t(500 + log); })));
		}
		result.id = uid(14);
		result.logId = uid(15);
		return result;
	});
	visit("recovery_finished", awaiting(TLogRecoveryFinishedRequest(), 16));
	each("confirm_running",
	     [](int size) { return awaiting(TLogConfirmRunningRequest(maybe(size, uid(17))), 18); });
	each_answer("peeked", peeked);
	each("peek", [](int size) {
		return awaiting(
		    TLogPeekRequest(19, Tag(-2, 520), true, false, maybe(size, std::pair<UID, int>(uid(20), 21))), 22);
	});
	each_answer("peek_streamed", [](int size) {
		TLogPeekStreamReply reply(peeked(size));
		reply.acknowledgeToken = maybe(size, uid(23));
		reply.sequence = 24;
		return reply;
	});
	visit("peek_stream", awaiting(TLogPeekStreamRequest(25, Tag(2, 526), true, 27), 28));
	visit("pop", awaiting(TLogPopRequest(29, 30, Tag(-8, 531)), 32));
	answer("committed", TLogCommitReply(33));
	each("commit", [](int size) {
		std::vector<uint16_t> logs = many(size, [](int index) { return uint16_t(534 + index); });
		return awaiting(
		    TLogCommitRequest(span(), Arena(), 35, 36, 37, 38, 39, "messages"_sr, 540, logs, maybe(size, uid(41))),
		    42);
	});
	visit("get_queuing_metrics", awaiting(TLogQueuingMetricsRequest(), 43));
	TLogQueuingMetricsReply metrics;
	metrics.localTime = 44.5;
	metrics.instanceID = 45;
	metrics.bytesDurable = 46;
	metrics.bytesInput = 47;
	metrics.storageBytes = StorageBytes(48, 49, 50, 51);
	metrics.v = 52;
	answer("queuing_metrics", metrics);
	each("disable_pop", [](int size) {
		TLogDisablePopRequest request(uid(53));
		request.debugID = maybe(size, uid(54));
		return awaiting(request, 55);
	});
	each("enable_pop", [](int size) {
		TLogEnablePopRequest request(uid(56));
		request.debugID = maybe(size, uid(57));
		return awaiting(request, 58);
	});
	visit("snapshot", awaiting(TLogSnapRequest("payload"_sr, uid(59), "log"_sr), 60));
	visit("track_recovery", awaiting(TrackTLogRecoveryRequest(61), 62));
	answer("recovery_tracked", TrackTLogRecoveryReply(63));
	visit("set_cluster_recovery_version", awaiting(setClusterRecoveryVersionRequest(64), 65));

	each("backup_worker", sample::backupWorker);
	each("log_set", sample::logSet);
	each("old_logs", sample::oldLogs);
	each("log_system", sample::logSystem);
}
