#include "fdbserver/DataDistributorInterface.h"

#include "../harness.h"
#include "areas.h"
#include "values.h"

void distribution() {
	each("distributor", sample::distributor);
	visit("halt_distributor", awaiting(HaltDataDistributorRequest(uid(1)), 2));
	each_answer("metrics", [](int size) {
		GetDataDistributorMetricsReply reply;
		reply.storageMetricsList = packed<DDMetricsRef>(
		    size, [](int index) { return DDMetricsRef(3 + index, 4 + index, numbered("begin", index)); });
		reply.midShardSize = maybe(size, int64_t(5));
		return reply;
	});
	GetDataDistributorMetricsRequest metrics(range(0), 6);
	metrics.midOnly = true;
	visit("get_metrics", awaiting(metrics, 7));
	each("snapshot", [](int size) {
		DistributorSnapRequest request("payload"_sr, uid(8));
		request.debugID = maybe(size, uid(9));
		return awaiting(request, 10);
	});
	answer("exclusion_safety", DistributorExclusionSafetyCheckReply(true));
	each("check_exclusion_safety", [](int size) {
		return awaiting(DistributorExclusionSafetyCheckRequest(many(size, sample::exclusion)), 11);
	});
	each("split_range", [](int size) {
		std::vector<Key> points = many(size, [](int index) { return Key(numbered("point", index)); });
		return awaiting(DistributorSplitRangeRequest(points), 12);
	});
	GetStorageWigglerStateReply wiggler;
	wiggler.primary = 1;
	wiggler.remote = 2;
	answer("wiggler_state", wiggler);
	visit("get_wiggler_state", awaiting(GetStorageWigglerStateRequest(), 13));
	each_answer("tenants_over_quota", [](int size) {
		TenantsOverStorageQuotaReply reply;
		for (int index = 0; index < size; ++index) {
			reply.tenants.insert(14 + index);
		}
		return reply;
	});
	visit("get_tenants_over_quota", awaiting(TenantsOverStorageQuotaRequest(), 17));

	each("consistency_scan", sample::consistencyScan);
	visit("halt_consistency_scan", awaiting(HaltConsistencyScanRequest(uid(18)), 19));
	each("blob_manager", sample::blobManager);
	visit("halt_blob_manager", awaiting(HaltBlobManagerRequest(uid(20)), 21));
	visit("halt_blob_granules", awaiting(HaltBlobGranulesRequest(uid(22)), 23));
	answer("blob_exclusion_safety", BlobManagerExclusionSafetyCheckReply(true));
	each("check_blob_exclusion_safety", [](int size) {
		return awaiting(BlobManagerExclusionSafetyCheckRequest(many(size, sample::exclusion)), 24);
	});
	answer("blob_blocked", BlobManagerBlockedReply(25));
	visit("get_blob_blocked", awaiting(BlobManagerBlockedRequest(), 26));
	each("blob_migrator", sample::blobMigrator);
	visit("halt_blob_migrator", awaiting(HaltBlobMigratorRequest(uid(27)), 28));
}
