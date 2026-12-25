#include "CrustaceanShards.h"

namespace {

struct Held {
	Reference<ShardsAffectedByTeamFailure> shards;
	CrustaceanOwnership* ownership;
};

std::map<const ShardsAffectedByTeamFailure*, Held>& holdings() {
	static auto* all = new std::map<const ShardsAffectedByTeamFailure*, Held>();
	return *all;
}

void releaseAbandoned() {
	auto& all = holdings();
	for (auto it = all.begin(); it != all.end();) {
		if (it->second.shards->isSoleOwner()) {
			crustacean_ownership_close(it->second.ownership);
			it = all.erase(it);
		} else {
			++it;
		}
	}
}

} // namespace

CrustaceanOwnership* crustaceanOwnership(const ShardsAffectedByTeamFailure* shards) {
	auto found = holdings().find(shards);
	if (found == holdings().end()) {
		releaseAbandoned();
		Held held{ Reference<ShardsAffectedByTeamFailure>::addRef(const_cast<ShardsAffectedByTeamFailure*>(shards)),
			       crustacean_ownership_open(toCrustacean(allKeys)) };
		found = holdings().emplace(shards, held).first;
	}
	return found->second.ownership;
}
