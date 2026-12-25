#pragma once
#include "CrustaceanDurability.h"
#include "CrustaceanHistory.h"
#include "fdbserver/DBCoreState.h"
#include "fdbserver/WorkerInterface.actor.h"

struct CrustaceanRegion {
	Version start;
	int32_t local, elsewhere;
	int8_t locality;
};
struct CrustaceanRegions {
	const CrustaceanRegion* first;
	size_t count;
};
struct CrustaceanKept {
	int32_t generation, set;
	Version begin, end;
};
struct CrustaceanRevision {
	Version recoverAt, knownCommitted, knownCommittedEverywhere;
};
struct CrustaceanRawSuccession {
	const Tag* tags;
	size_t count;
	int32_t oldRouterTags, routerTags;
	int32_t inheritsState, inheritsSingleState, inheritedStateTags;
	int32_t singleState, stateTags;
	int8_t region;
};
enum class CrustaceanRecruiter : int32_t { Primary, Remote };
enum class CrustaceanHeir : int32_t { Primary, Satellite, Remote };
extern "C" {
void crustacean_take_over(CrustaceanUid,
                          const CrustaceanRegions* generations,
                          size_t count,
                          void* context,
                          void (*keep)(void* context, CrustaceanKept));
CrustaceanRevision crustacean_ending_revise(Version end,
                                            Version knownCommitted,
                                            const CrustaceanLocked* durable,
                                            size_t count);
void crustacean_extra_locks(const CrustaceanQuorumHistory*,
                            void* context,
                            void (*lock)(void* context, int32_t generation, int32_t set));
void crustacean_router_stages(const CrustaceanQuorumHistory*,
                              Version start,
                              CrustaceanRecruiter,
                              void* context,
                              void (*stage)(void* context, int32_t generation, Version start));
void crustacean_succession_stored(const CrustaceanRawSuccession*,
                                  CrustaceanHeir,
                                  void* context,
                                  void (*store)(void* context, CrustaceanTag));
void crustacean_succession_recovered(const CrustaceanRawSuccession*,
                                     CrustaceanHeir,
                                     CrustaceanPlacement*,
                                     size_t servers,
                                     void* context,
                                     void (*recover)(void* context, size_t server, CrustaceanTag));
}

struct CrustaceanStage {
	int32_t generation;
	Version start;

	static std::vector<CrustaceanStage> all(TagPartitionedLogSystem const& system,
	                                        Version start,
	                                        CrustaceanRecruiter recruiter);
};

struct CrustaceanLock {
	int32_t generation, set;

	static std::vector<CrustaceanLock> extra(std::vector<Reference<LogSet>> const& logs,
	                                         std::vector<OldLogData> const& oldLogs);
};

Optional<DBCoreState> crustaceanTakeover(UID dbgid, DBCoreState const& state, LocalityData const& locality);

class CrustaceanSuccession {
public:
	CrustaceanSuccession(TagPartitionedLogSystem const& old,
	                     TagPartitionedLogSystem const& next,
	                     std::vector<Tag> const& tags,
	                     int8_t region);

	std::vector<Tag> stored(CrustaceanHeir heir) const;
	void bequeath(CrustaceanHeir heir, LogSet const& logs, std::vector<InitializeTLogRequest>& requests) const;

private:
	const std::vector<Tag> tags;
	CrustaceanRawSuccession succession;
};
