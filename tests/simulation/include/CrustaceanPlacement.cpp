#include "CrustaceanPlacement.h"

void LogSet::populateSatelliteTagLocations(int logRouterTags, int oldLogRouterTags, int txsTags, int oldTxsTags) {
	satelliteTagLocations.clear();
	satelliteTagLocations.resize(std::max({ logRouterTags, oldLogRouterTags, txsTags, oldTxsTags }) + 1);
	CrustaceanTopology topology(tLogPolicy, tLogLocalities);
	crustacean_satellites_balance(topology.view(),
	                              { logRouterTags, oldLogRouterTags, txsTags, oldTxsTags },
	                              &satelliteTagLocations,
	                              [](void* teams, size_t team, int32_t server) {
		                              (*static_cast<std::vector<std::vector<int>>*>(teams))[team].push_back(server);
	                              });
	updateLocalitySet(tLogLocalities);
}

int LogSet::bestLocationFor(Tag tag) {
	return crustacean_placement_preferred(CrustaceanLogServers::of(*this), CrustaceanTag::from(tag));
}

void LogSet::updateLocalitySet(std::vector<LocalityData> const& localities) {
	logServerSet = tLogPolicy ? Reference<LocalitySet>(new CrustaceanLogServers(*this, localities)) : Reference<LocalitySet>();
	logEntryArray.clear();
	logEntryArray.reserve(localities.size());
	for (int i = 0; i < localities.size(); i++) {
		logEntryArray.push_back(LocalityEntry(i));
	}
}

bool LogSet::satisfiesPolicy(const std::vector<LocalityEntry>& locations) {
	static_assert(sizeof(LocalityEntry) == sizeof(int32_t));
	return crustacean_placement_is_enough(CrustaceanLogServers::of(*this),
	                                      { reinterpret_cast<const int32_t*>(locations.data()), locations.size() });
}

void LogSet::getPushLocations(VectorRef<Tag> tags, std::vector<int>& locations, int locationOffset, bool allLocations) {
	if (allLocations && locality != tagLocalitySatellite) {
		TraceEvent("AllLocationsSet").log();
		for (int i = 0; i < logServers.size(); i++) {
			locations.push_back(locationOffset + i);
		}
	} else {
		CrustaceanIndexes found =
		    crustacean_placement_locate(CrustaceanLogServers::of(*this), { tags.begin(), size_t(tags.size()) });
		for (size_t i = 0; i < found.count; i++) {
			locations.push_back(locationOffset + found.first[i]);
		}
	}
}
