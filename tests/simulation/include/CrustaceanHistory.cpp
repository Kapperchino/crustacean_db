#include "CrustaceanHistory.h"
#include "fdbserver/TagPartitionedLogSystem.actor.h"

CrustaceanHistoryView::CrustaceanHistoryView(TagPartitionedLogSystem const& system) {
	add(system.oldLogData);
	history = { view(system.tLogs, invalidVersion, system.logRouterTags, system.txsTags),
		        old.data(),
		        old.size(),
		        system.recoverAt.orDefault(invalidVersion),
		        system.recoveredAt.orDefault(invalidVersion),
		        system.stopped };
}

CrustaceanHistoryView::CrustaceanHistoryView(std::vector<Reference<LogSet>> const& logs,
                                             std::vector<OldLogData> const& oldLogs) {
	add(oldLogs);
	history = { view(logs, invalidVersion, 0, 0), old.data(), old.size(), invalidVersion, invalidVersion, true };
}

void CrustaceanHistoryView::add(std::vector<OldLogData> const& oldLogs) {
	for (auto const& generation : oldLogs) {
		old.push_back(view(generation.tLogs, generation.epochEnd, generation.logRouterTags, generation.txsTags));
	}
}

CrustaceanGeneration CrustaceanHistoryView::view(std::vector<Reference<LogSet>> const& logs,
                                                 Version end,
                                                 int routerTags,
                                                 int txsTags) {
	auto identify = [this](auto const& workers) -> CrustaceanIds {
		ids.emplace_back();
		for (auto const& worker : workers) {
			ids.back().push_back(worker->get().id());
		}
		return { ids.back().data(), ids.back().size() };
	};
	sets.emplace_back();
	for (auto const& set : logs) {
		sets.back().push_back({ set->logServerSet ? CrustaceanLogServers::of(*set) : nullptr,
		                        set->startVersion,
		                        identify(set->logServers),
		                        identify(set->logRouters),
		                        identify(set->backupWorkers),
		                        uint32_t(set->tLogVersion.version),
		                        set->isLocal,
		                        set->locality });
	}
	return { sets.back().data(), sets.back().size(), end, routerTags, txsTags };
}
