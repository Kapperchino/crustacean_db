#include "fdbserver/MasterInterface.h"
#include "fdbserver/ResolverInterface.h"

#include "../harness.h"
#include "areas.h"
#include "values.h"

namespace {

StateTransactionRef stateTransaction(Arena& arena, int index) {
	return StateTransactionRef(index != 1,
	                           mutations(arena, 2 * index),
	                           maybe(index, packed<int64_t>(arena, index, [](int at) { return int64_t(500 + at); })));
}

CommitTransactionRef transaction(Arena& arena, int index) {
	CommitTransactionRef transaction;
	transaction.read_conflict_ranges = packed<KeyRangeRef>(arena, index, range);
	transaction.write_conflict_ranges = packed<KeyRangeRef>(arena, index + 1, range);
	transaction.mutations = mutations(arena, 3);
	transaction.read_snapshot = 1000 + index;
	transaction.report_conflicting_keys = index == 1;
	transaction.lock_aware = index != 1;
	transaction.spanContext = maybe(index, span());
	return transaction;
}

GetRawCommittedVersionReply taggedVersions(int size, uint16_t first, int64_t step) {
	GetRawCommittedVersionReply reply;
	reply.version = 1;
	reply.locked = false;
	reply.minKnownCommittedVersion = 2;
	for (int index = 0; index < size; ++index) {
		reply.ssVersionVectorDelta.setVersion(Tag(index / 2 - 1, first + index), 1000 + step * index);
	}
	return reply;
}

}

void sequencing() {
	each("master", sample::master);
	MasterInterface master = reload(sample::master(0));
	answer("master_endpoints",
	       std::vector<Endpoint>{ master.getCommitVersion.getEndpoint(),
	                              master.getLiveCommittedVersion.getEndpoint(),
	                              master.reportLiveCommittedVersion.getEndpoint(),
	                              master.updateRecoveryData.getEndpoint() });

	visit("change_coordinators", awaiting(ChangeCoordinatorsRequest("description:id@127.0.0.1:4500"_sr, uid(2)), 3));
	visit("get_commit_version", awaiting(GetCommitVersionRequest(span(), 4, 5, uid(6)), 7));
	each_answer("commit_version", [](int size) {
		GetCommitVersionReply reply(8, 9, 10);
		reply.resolverChanges =
		    packed<ResolverMoveRef>(size, [](int index) { return ResolverMoveRef(range(index), 11 + index); });
		reply.resolverChangesVersion = 12;
		return reply;
	});
	answer("previous_log_commit", GetTLogPrevCommitVersionReply());
	each("update_recovery_data", [](int size) {
		return awaiting(UpdateRecoveryDataRequest(
		                    13, 14, many(size, sample::commitProxy), many(size, sample::resolver), maybe(size, int64_t(15)), -4),
		                16);
	});
	each("report_committed_version", [](int size) {
		std::vector<Tag> written = tags(size);
		return awaiting(
		    ReportRawCommittedVersionRequest(17,
		                                     true,
		                                     maybe(size, Value("metadata"_sr)),
		                                     18,
		                                     maybe(size, Version(19)),
		                                     maybe(size, std::set<Tag>(written.begin(), written.end()))),
		    20);
	});
	each("get_live_committed_version", [](int size) {
		return awaiting(GetRawCommittedVersionRequest(span(), maybe(size, uid(21)), 22), 23);
	});
	each_answer("live_committed_version", [](int size) {
		GetRawCommittedVersionReply reply;
		reply.debugID = maybe(size, uid(24));
		reply.version = 25;
		reply.locked = true;
		reply.metadataVersion = maybe(size, Value("metadata"_sr));
		reply.minKnownCommittedVersion = 26;
		reply.ssVersionVectorDelta = VersionVector(27);
		return reply;
	});

	each_answer("tagged_versions", [](int size) { return taggedVersions(size, 300, 1); });
	const int64_t steps[] = { 1, 300, 70000, 5000000000 };
	for (int index = 0; index < 4; ++index) {
		answer("version_steps/" + std::to_string(index), taggedVersions(4, 7, steps[index]));
	}
	each("resolver", sample::resolver);
	each("resolve_batch", [](int size) {
		ResolveTransactionBatchRequest request;
		request.spanContext = span();
		request.prevVersion = 28;
		request.version = 29;
		request.lastReceivedVersion = 30;
		request.transactions = packed<CommitTransactionRef>(
		    request.arena, size, [&](int index) { return transaction(request.arena, index); });
		request.txnStateTransactions = packed<int>(request.arena, size, [](int index) { return 31 + index; });
		request.debugID = maybe(size, uid(32));
		std::vector<Tag> written = tags(size);
		request.writtenTags = std::set<Tag>(written.begin(), written.end());
		return awaiting(request, 33);
	});
	each_answer("resolved_batch", [](int size) {
		ResolveTransactionBatchReply reply;
		reply.committed = packed<uint8_t>(reply.arena, size, [](int index) { return uint8_t(1 + index); });
		reply.debugID = maybe(size, uid(34));
		for (int version = 0; version < size; ++version) {
			reply.stateMutations.push_back(
			    reply.arena, packed<StateTransactionRef>(reply.arena, version, [&](int index) {
				    return stateTransaction(reply.arena, index);
			    }));
			reply.conflictingKeyRangeMap[35 + version] =
			    packed<int>(reply.arena, version, [](int index) { return 36 + index; });
		}
		reply.privateMutations =
		    packed<StringRef>(reply.arena, size, [](int index) { return numbered("private", index); });
		reply.privateMutationCount = 37;
		for (int index = 0; index < size; ++index) {
			reply.tpcvMap[38 + index] = 39 + index;
		}
		std::vector<Tag> written = tags(size);
		reply.writtenTags = std::set<Tag>(written.begin(), written.end());
		return reply;
	});
	visit("get_resolution_metrics", awaiting(ResolutionMetricsRequest(), 40));
	answer("resolution_metrics", ResolutionMetricsReply(41));
	ResolutionSplitRequest split;
	split.range = range(0);
	split.offset = 42;
	split.front = true;
	visit("resolution_split", awaiting(split, 43));
	ResolutionSplitReply halved;
	halved.key = "middle"_sr;
	halved.used = 44;
	answer("resolution_halved", halved);
	each("transaction_state", [](int size) {
		TxnStateRequest request;
		request.data = rows(request.arena, size);
		request.sequence = 45;
		request.last = true;
		request.broadcastInfo = many(size, reachable);
		return awaiting(request, 46);
	});
}
