#include "fdbclient/BlobGranuleCommon.h"
#include "fdbclient/BlobWorkerInterface.h"
#include "fdbclient/CommitProxyInterface.h"

#include "../harness.h"
#include "areas.h"

namespace {

BlobWorkerInterface worker(int index) {
	BlobWorkerInterface worker(locality(index), uid(100 + index));
	open(worker.waitFailure, 110 + index);
	return worker;
}

BlobGranuleCipherKey cipher(int base) {
	BlobGranuleCipherKey key;
	key.encryptDomainId = base;
	key.baseCipherId = base + 1;
	key.baseCipherKCV = base + 2;
	key.salt = base + 3;
	key.baseCipher = numbered("cipher", base);
	return key;
}

BlobFilePointerRef file(int index) {
	BlobFilePointerRef file;
	file.filename = numbered("file", index);
	file.offset = 120 + index;
	file.length = 130 + index;
	file.fullFileLength = 140 + index;
	file.fileVersion = 150 + index;
	if (index != 1) {
		BlobGranuleCipherKeysCtx keys;
		keys.textCipherKey = cipher(160 + 10 * index);
		keys.headerCipherKey = cipher(200 + 10 * index);
		keys.ivRef = numbered("vector", index);
		file.cipherKeysCtx = keys;
	}
	return file;
}

BlobGranuleChunkRef chunk(Arena& arena, int index) {
	BlobGranuleChunkRef chunk;
	chunk.keyRange = range(index);
	chunk.includedVersion = 240 + index;
	chunk.snapshotVersion = 250 + index;
	chunk.snapshotFile = maybe(index, file(index));
	for (int each = 0; each < index; ++each) {
		chunk.deltaFiles.push_back(arena, file(each));
		chunk.newDeltas.push_back(arena, MutationsAndVersionRef(mutations(arena, each), 260 + each, 270 + each));
	}
	chunk.tenantPrefix = maybe(index, KeyRef("prefix"_sr));
	return chunk;
}

void assignments() {
	each("worker", worker);
	BlobWorkerInterface loaded = reload(worker(1));
	answer("worker_endpoints",
	       std::vector<Endpoint>{ loaded.blobGranuleFileRequest.getEndpoint(),
	                              loaded.assignBlobRangeRequest.getEndpoint(),
	                              loaded.revokeBlobRangeRequest.getEndpoint(),
	                              loaded.granuleAssignmentsRequest.getEndpoint(),
	                              loaded.granuleStatusStreamRequest.getEndpoint(),
	                              loaded.haltBlobWorker.getEndpoint(),
	                              loaded.flushGranuleRequest.getEndpoint(),
	                              loaded.minBlobVersionRequest.getEndpoint() });
	RevokeBlobRangeRequest revoke;
	revoke.keyRange = range(0);
	revoke.managerEpoch = 1;
	revoke.managerSeqno = 2;
	revoke.dispose = true;
	visit("revoke", awaiting(revoke, 3));
	AssignBlobRangeRequest assign;
	assign.keyRange = range(1);
	assign.managerEpoch = 4;
	assign.managerSeqno = 5;
	assign.type = AssignRequestType::Continue;
	visit("assign", awaiting(assign, 6));
	MinBlobVersionRequest minimum;
	minimum.grv = 7;
	visit("get_minimum_version", awaiting(minimum, 8));
	MinBlobVersionReply lowest;
	lowest.version = 9;
	answer("minimum_version", lowest);
	visit("stream_status", awaiting(GranuleStatusStreamRequest(10), 11));
	each_answer("status", [](int size) {
		GranuleStatusReply reply;
		reply.acknowledgeToken = maybe(size, uid(12));
		reply.sequence = 13;
		reply.granuleRange = range(size);
		reply.doSplit = size != 1;
		reply.writeHotSplit = size == 1;
		reply.initialSplitTooBig = size == 3;
		reply.continueEpoch = 14;
		reply.continueSeqno = 15;
		reply.granuleID = uid(16);
		reply.startVersion = 17;
		reply.blockedVersion = 18;
		reply.mergeCandidate = size == 0;
		reply.originalEpoch = 19;
		reply.originalSeqno = 20;
		reply.proposedSplitKey = maybe(size, Key("split"_sr));
		return reply;
	});
	visit("halt", awaiting(HaltBlobWorkerRequest(21, uid(22)), 23));
	visit("get_assignments", awaiting(GetGranuleAssignmentsRequest(24), 25));
	each_answer("assignments", [](int size) {
		GetGranuleAssignmentsReply reply;
		reply.assignments = packed<GranuleAssignmentRef>(
		    reply.arena, size, [](int index) { return GranuleAssignmentRef(range(index), 26 + index, 29 + index); });
		return reply;
	});
	visit("flush", awaiting(FlushGranuleRequest(32, range(0), 33, true), 34));
}

void granules() {
	BlobGranuleFileRequest files;
	files.keyRange = range(0);
	files.beginVersion = 35;
	files.readVersion = 36;
	files.canCollapseBegin = false;
	files.tenantInfo = tenant();
	files.summarize = true;
	visit("get_files", awaiting(files, 37));
	each_answer("files", [](int size) {
		BlobGranuleFileReply reply;
		for (int index = 0; index < size; ++index) {
			reply.chunks.push_back(reply.arena, chunk(reply.arena, index));
		}
		return reply;
	});
	each("get_locations", [](int size) {
		return awaiting(GetBlobGranuleLocationsRequest(span(),
		                                               tenant(),
		                                               "begin"_sr,
		                                               maybe(size, KeyRef("end"_sr)),
		                                               38,
		                                               size == 1,
		                                               size != 1,
		                                               39,
		                                               Arena()),
		                40);
	});
	each_answer("locations", [](int size) {
		GetBlobGranuleLocationsReply reply;
		reply.results = many(
		    size, [](int index) { return std::pair<KeyRangeRef, UID>(range(index), uid(41 + index)); });
		reply.bwInterfs = many(size, worker);
		reply.more = true;
		return reply;
	});
}

}

void blobs() {
	assignments();
	granules();
}
