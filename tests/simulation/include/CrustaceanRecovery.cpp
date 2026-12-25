#include "CrustaceanRecovery.h"
#include "fdbserver/TagPartitionedLogSystem.actor.h"

static std::vector<CoreTLogSet> const& setsOf(DBCoreState const& state, int generation) {
	return generation ? state.oldTLogData[generation - 1].tLogs : state.tLogs;
}

static std::vector<CoreTLogSet> promoted(DBCoreState const& state, CrustaceanKept const& kept) {
	CoreTLogSet set = setsOf(state, kept.generation)[kept.set];
	set.isLocal = true;
	return { set };
}

static OldTLogCoreData retained(DBCoreState const& state, CrustaceanKept const& kept) {
	OldTLogCoreData old = state.oldTLogData[kept.generation - 1];
	if (kept.set >= 0) {
		old.tLogs = promoted(state, kept);
		old.logRouterTags = 0;
		old.epochBegin = kept.begin;
		old.epochEnd = kept.end;
	}
	return old;
}

static DBCoreState survivorOf(DBCoreState const& state, std::vector<CrustaceanKept> const& kept) {
	DBCoreState next = state;
	next.tLogs = promoted(state, kept[0]);
	next.logRouterTags = 0;
	next.txsTags = kept[0].generation ? state.oldTLogData[kept[0].generation - 1].txsTags : state.txsTags;
	next.oldTLogData.clear();
	for (size_t i = 1; i < kept.size(); i++) {
		next.oldTLogData.push_back(retained(state, kept[i]));
	}
	return next;
}

std::vector<CrustaceanStage> CrustaceanStage::all(TagPartitionedLogSystem const& system,
                                                  Version start,
                                                  CrustaceanRecruiter recruiter) {
	std::vector<CrustaceanStage> stages;
	crustacean_router_stages(CrustaceanHistoryView(system).get(),
	                         start,
	                         recruiter,
	                         &stages,
	                         [](void* stages, int32_t generation, Version start) {
		                         static_cast<std::vector<CrustaceanStage>*>(stages)->push_back({ generation, start });
	                         });
	return stages;
}

std::vector<CrustaceanLock> CrustaceanLock::extra(std::vector<Reference<LogSet>> const& logs,
                                                  std::vector<OldLogData> const& oldLogs) {
	std::vector<CrustaceanLock> locks;
	crustacean_extra_locks(CrustaceanHistoryView(logs, oldLogs).get(),
	                       &locks,
	                       [](void* locks, int32_t generation, int32_t set) {
		                       static_cast<std::vector<CrustaceanLock>*>(locks)->push_back({ generation, set });
	                       });
	return locks;
}

Optional<DBCoreState> crustaceanTakeover(UID dbgid, DBCoreState const& state, LocalityData const& locality) {
	std::deque<std::vector<CrustaceanRegion>> regions;
	std::vector<CrustaceanRegions> generations;
	for (int generation = 0; generation <= state.oldTLogData.size(); generation++) {
		regions.emplace_back();
		for (auto const& set : setsOf(state, generation)) {
			const bool elsewhere = !set.tLogLocalities.empty() && set.tLogLocalities[0].dcId() != locality.dcId();
			regions.back().push_back({ set.startVersion, set.isLocal, elsewhere, set.locality });
		}
		generations.push_back({ regions.back().data(), regions.back().size() });
	}
	std::vector<CrustaceanKept> kept;
	crustacean_take_over(
	    CrustaceanUid::from(dbgid), generations.data(), generations.size(), &kept, [](void* kept, CrustaceanKept next) {
		    static_cast<std::vector<CrustaceanKept>*>(kept)->push_back(next);
	    });
	return kept.empty() ? Optional<DBCoreState>() : survivorOf(state, kept);
}

CrustaceanSuccession::CrustaceanSuccession(TagPartitionedLogSystem const& old,
                                           TagPartitionedLogSystem const& next,
                                           std::vector<Tag> const& allTags,
                                           int8_t region)
  : tags(allTags) {
	int inherited = old.txsTags;
	bool single = old.tLogs.size() && old.getTLogVersion() < TLogVersion::V4;
	for (auto const& generation : old.oldLogData) {
		inherited = std::max<int>(inherited, generation.txsTags);
		single = single || generation.tLogs[0]->tLogVersion < TLogVersion::V4;
	}
	succession = { tags.data(),
		           tags.size(),
		           old.logRouterTags,
		           next.logRouterTags,
		           !old.tLogs.empty(),
		           single,
		           inherited,
		           next.getTLogVersion() < TLogVersion::V4,
		           next.txsTags,
		           region };
}

std::vector<Tag> CrustaceanSuccession::stored(CrustaceanHeir heir) const {
	std::vector<Tag> stored;
	crustacean_succession_stored(&succession, heir, &stored, [](void* stored, CrustaceanTag tag) {
		static_cast<std::vector<Tag>*>(stored)->push_back(tag.decoded());
	});
	return stored;
}

void CrustaceanSuccession::bequeath(CrustaceanHeir heir,
                                    LogSet const& logs,
                                    std::vector<InitializeTLogRequest>& requests) const {
	crustacean_succession_recovered(&succession,
	                                heir,
	                                CrustaceanLogServers::of(logs),
	                                requests.size(),
	                                &requests,
	                                [](void* requests, size_t server, CrustaceanTag tag) {
		                                auto& shares = *static_cast<std::vector<InitializeTLogRequest>*>(requests);
		                                shares[server].recoverTags.push_back(tag.decoded());
	                                });
}
