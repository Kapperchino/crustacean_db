#pragma once
#include "CrustaceanBytes.h"
#include "fdbserver/ShardsAffectedByTeamFailure.h"

static_assert(sizeof(UID) == 2 * sizeof(uint64_t));

struct CrustaceanMoveKeys {
	const CrustaceanKey* first;
	size_t count;
};
struct CrustaceanMoveIds {
	const UID* first;
	size_t count;
};
struct CrustaceanMoveTeam {
	CrustaceanMoveIds servers;
	int32_t primary;
};
struct CrustaceanTeams {
	const CrustaceanMoveTeam* first;
	size_t count;
};
struct CrustaceanId {
	uint64_t part[2];
};
struct CrustaceanSpanVisitor {
	void* context;
	void (*visit)(void* context, CrustaceanSpan);
};
struct CrustaceanTenureVisitor {
	void* context;
	void (*visit)(void* context, CrustaceanSpan, CrustaceanTeams owners, CrustaceanTeams previous);
};
struct CrustaceanOwnership;

extern "C" {
CrustaceanOwnership* crustacean_ownership_open(CrustaceanSpan whole);
void crustacean_ownership_close(CrustaceanOwnership*);
size_t crustacean_ownership_size(const CrustaceanOwnership*);
size_t crustacean_ownership_burden(const CrustaceanOwnership*, CrustaceanId server);
size_t crustacean_ownership_shard_count(const CrustaceanOwnership*, CrustaceanMoveTeam);
void crustacean_ownership_shards_of(const CrustaceanOwnership*, CrustaceanMoveTeam, CrustaceanSpanVisitor);
void crustacean_ownership_containing(const CrustaceanOwnership*, CrustaceanKey, CrustaceanTenureVisitor);
void crustacean_ownership_intersecting(const CrustaceanOwnership*, CrustaceanSpan, CrustaceanTenureVisitor);
void crustacean_ownership_define(const CrustaceanOwnership*, CrustaceanSpan shard);
void crustacean_ownership_reassign(const CrustaceanOwnership*, CrustaceanSpan moved, CrustaceanTeams destinations);
void crustacean_ownership_replace(const CrustaceanOwnership*,
                                  CrustaceanSpan shard,
                                  CrustaceanTeams sources,
                                  CrustaceanTeams destinations);
void crustacean_ownership_settle(const CrustaceanOwnership*, CrustaceanSpan moved);
void crustacean_ownership_forget_server(const CrustaceanOwnership*, CrustaceanSpan range, CrustaceanId server);
int32_t crustacean_ownership_find_flaw(const CrustaceanOwnership*, CrustaceanSpanVisitor);
}

using CrustaceanTeamList = std::vector<ShardsAffectedByTeamFailure::Team>;
using CrustaceanTenure = std::pair<CrustaceanTeamList, CrustaceanTeamList>;

CrustaceanOwnership* crustaceanOwnership(const ShardsAffectedByTeamFailure*);

static inline CrustaceanSpan toCrustacean(const KeyRangeRef& range) {
	return { toCrustacean(range.begin), toCrustacean(range.end) };
}
static inline KeyRangeRef toRef(const CrustaceanSpan& span) {
	return KeyRangeRef(toRef(span.begin), toRef(span.end));
}
static inline KeyRange toRange(const CrustaceanSpan& span) {
	return KeyRange(toRef(span));
}
static inline CrustaceanId toCrustacean(const UID& id) {
	return { { id.first(), id.second() } };
}
inline CrustaceanMoveIds toCrustacean(const std::vector<UID>& ids) {
	return { ids.data(), ids.size() };
}
inline CrustaceanMoveTeam toCrustacean(const ShardsAffectedByTeamFailure::Team& team) {
	return { toCrustacean(team.servers), team.primary };
}

class CrustaceanTeamsView {
public:
	explicit CrustaceanTeamsView(const CrustaceanTeamList& teams) {
		for (const auto& team : teams) {
			raw.push_back(toCrustacean(team));
		}
	}
	operator CrustaceanTeams() const { return { raw.data(), raw.size() }; }

private:
	std::vector<CrustaceanMoveTeam> raw;
};

inline CrustaceanTeamList fromCrustacean(const CrustaceanTeams& teams) {
	CrustaceanTeamList list;
	for (size_t i = 0; i < teams.count; i++) {
		const CrustaceanMoveIds& servers = teams.first[i].servers;
		list.emplace_back(std::vector<UID>(servers.first, servers.first + servers.count), teams.first[i].primary);
	}
	return list;
}
