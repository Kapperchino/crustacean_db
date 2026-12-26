#include "CrustaceanClientFeed.h"
#include "fdbclient/SystemData.h"

static_assert(sizeof(UID) == 2 * sizeof(uint64_t));

static CrustaceanFeedBatch batchOf(const MutationsAndVersionRef& batch) {
	if (batch.mutations.size() == 1 && batch.mutations.back().param1 == lastEpochEndPrivateKey) {
		Version rollback;
		BinaryReader br(batch.mutations.back().param2, Unversioned());
		br >> rollback;
		return { batch.version, 2, rollback };
	}
	return { batch.version, batch.mutations.empty() ? 0 : 1, invalidVersion };
}

static std::vector<int64_t> versionsOf(const VectorRef<MutationsAndVersionRef>& batches) {
	std::vector<int64_t> versions;
	versions.reserve(batches.size());
	for (const auto& batch : batches) {
		versions.push_back(batch.version);
	}
	return versions;
}

bool CrustaceanFeedCheck::wants(const MutationsAndVersionRef& batch) {
	return crustacean_feed_check_wants(checking.get(), batchOf(batch));
}

Version CrustaceanFeedMerge::nextRound(std::vector<int>& streams) {
	streams.clear();
	return crustacean_feed_merge_round(merge.get(), { &streams, [](void* streams, size_t stream) {
		                                                 static_cast<std::vector<int>*>(streams)->push_back(stream);
	                                                 } });
}

CrustaceanFeedCached crustaceanFeedCached(const Reference<ChangeFeedCacheData>& data) {
	return data ? CrustaceanFeedCached{ 1, data->active, data->version, data->latest, data->popped }
	            : CrustaceanFeedCached{ 0, 0, invalidVersion, invalidVersion, invalidVersion };
}

size_t crustaceanFeedUnsaved(const VectorRef<MutationsAndVersionRef>& batches, Version latest) {
	const auto versions = versionsOf(batches);
	return crustacean_feed_unsaved({ versions.data(), versions.size() }, latest);
}

CrustaceanClientFeedExtent crustaceanFeedWanted(const VectorRef<MutationsAndVersionRef>& batches, Version begin, Version end) {
	const auto versions = versionsOf(batches);
	return crustacean_feed_wanted({ versions.data(), versions.size() }, begin, end);
}

std::vector<CrustaceanFeedStretch> crustaceanFeedStretches(const std::vector<KeyRangeLocationInfo>& locations) {
	std::vector<std::vector<UID>> ids;
	std::vector<CrustaceanItems<UID>> teams;
	for (const auto& location : locations) {
		ASSERT(location.locations->size() > 0);
		ids.emplace_back();
		for (int i = 0; i < location.locations->size(); i++) {
			ids.back().push_back(location.locations->getId(i));
		}
	}
	for (const auto& team : ids) {
		teams.push_back({ team.data(), team.size() });
	}
	std::vector<CrustaceanFeedStretch> stretches;
	crustacean_feed_stretches({ teams.data(), teams.size() }, { &stretches, [](void* stretches, CrustaceanFeedStretch stretch) {
		                                                           static_cast<std::vector<CrustaceanFeedStretch>*>(stretches)
		                                                               ->push_back(stretch);
	                                                           } });
	return stretches;
}

Version crustaceanLowestFeedVersion(const std::vector<CrustaceanFeedFollower>& followers, double grace) {
	return crustacean_feed_lowest_version({ followers.data(), followers.size() }, now(), grace);
}
