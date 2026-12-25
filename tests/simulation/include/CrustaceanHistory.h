#pragma once
#include "CrustaceanPlacement.h"

struct TagPartitionedLogSystem;
struct OldLogData;

struct CrustaceanIds {
	const UID* first;
	size_t count;
};
struct CrustaceanLogSet {
	const CrustaceanPlacement* placement;
	Version start;
	CrustaceanIds servers, routers, backups;
	uint32_t format;
	int32_t local;
	int8_t locality;
};
struct CrustaceanGeneration {
	const CrustaceanLogSet* sets;
	size_t count;
	Version end;
	int32_t routerTags, transactionStateTags;
};
struct CrustaceanQuorumHistory {
	CrustaceanGeneration current;
	const CrustaceanGeneration* old;
	size_t oldCount;
	Version recoverAt, recoveredAt;
	int32_t stopped;
};

class CrustaceanHistoryView : NonCopyable {
public:
	explicit CrustaceanHistoryView(TagPartitionedLogSystem const& system);
	CrustaceanHistoryView(std::vector<Reference<LogSet>> const& logs, std::vector<OldLogData> const& oldLogs);

	const CrustaceanQuorumHistory* get() const { return &history; }

private:
	CrustaceanGeneration view(std::vector<Reference<LogSet>> const& sets, Version end, int routerTags, int txsTags);
	void add(std::vector<OldLogData> const& oldLogs);

	std::deque<std::vector<UID>> ids;
	std::deque<std::vector<CrustaceanLogSet>> sets;
	std::vector<CrustaceanGeneration> old;
	CrustaceanQuorumHistory history;
};
