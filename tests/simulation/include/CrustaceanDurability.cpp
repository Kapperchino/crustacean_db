#include "CrustaceanDurability.h"

Optional<std::tuple<Version, Version, CrustaceanLockResults>> crustaceanDurable(
    UID dbgid,
    LogSet const& logs,
    std::vector<Optional<TLogLockResult>> const& replies,
    Version epochEnd,
    Optional<Version> previousEnd) {
	std::vector<CrustaceanLocked> locked;
	CrustaceanLockResults results;
	for (size_t server = 0; server < replies.size(); server++) {
		if (replies[server].present()) {
			results.push_back(replies[server].get());
			locked.push_back({ results.back().end, results.back().knownCommittedVersion });
		} else {
			TraceEvent("GetDurableResultNoResponse").detail("TLog", logs.logServers[server]->get().id());
			locked.push_back({ invalidVersion, invalidVersion });
		}
	}
	CrustaceanLocked durable = crustacean_durable(CrustaceanLogServers::of(logs),
	                                              { dbgid,
	                                                logs.tLogReplicationFactor,
	                                                logs.tLogWriteAntiQuorum,
	                                                locked.data(),
	                                                locked.size(),
	                                                epochEnd,
	                                                previousEnd.orDefault(invalidVersion) });
	Optional<std::tuple<Version, Version, CrustaceanLockResults>> conclusion;
	if (durable.end != invalidVersion) {
		std::sort(results.begin(), results.end(), [](auto const& a, auto const& b) { return a.end < b.end; });
		conclusion = std::make_tuple(durable.knownCommitted, durable.end, results);
	}
	return conclusion;
}

Version crustaceanRecoverable(std::vector<std::tuple<int, CrustaceanLockResults>> const& groups,
                              std::vector<std::vector<uint16_t>> const& places,
                              Version durable,
                              Version knownCommitted,
                              uint16_t lastPlace) {
	std::deque<std::vector<CrustaceanUnconfirmed>> unconfirmed;
	std::deque<std::vector<CrustaceanWitness>> witnesses;
	std::vector<CrustaceanWitnesses> views;
	for (size_t group = 0; group < groups.size(); group++) {
		auto const& results = std::get<1>(groups[group]);
		witnesses.emplace_back();
		for (size_t server = 0; server < results.size(); server++) {
			unconfirmed.emplace_back();
			for (auto const& known : results[server].unknownCommittedVersions) {
				unconfirmed.back().push_back(
				    { known.version, known.prev, known.tLogLocIds.data(), known.tLogLocIds.size() });
			}
			witnesses.back().push_back(
			    { places[group][server], unconfirmed.back().data(), unconfirmed.back().size() });
		}
		views.push_back({ witnesses.back().data(), witnesses.back().size() });
	}
	return crustacean_recoverable(views.data(), views.size(), knownCommitted, durable, lastPlace);
}
