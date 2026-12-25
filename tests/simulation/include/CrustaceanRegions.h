#pragma once
#include "fdbserver/LogSystemConfig.h"

struct CrustaceanResident {
	int8_t locality, elsewhere;
};
struct CrustaceanRegionPair {
	int8_t primary, remote;
};
extern "C" CrustaceanRegionPair crustacean_regions(const CrustaceanResident* logs, size_t count);

inline std::pair<int8_t, int8_t> crustaceanRegions(LogSystemConfig const& config, Optional<Key> const& dcId) {
	std::vector<CrustaceanResident> logs;
	auto add = [&](std::vector<TLogSet> const& sets) {
		for (auto const& set : sets) {
			for (auto const& log : set.tLogs) {
				const bool here = log.present() && log.interf().filteredLocality.dcId() == dcId;
				logs.push_back({ set.locality, !here });
			}
		}
	};
	add(config.tLogs);
	for (auto const& old : config.oldTLogs) {
		add(old.tLogs);
	}
	const auto regions = crustacean_regions(logs.data(), logs.size());
	return { regions.primary, regions.remote };
}
