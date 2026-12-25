#pragma once
#include "CrustaceanHistory.h"

enum class CrustaceanCursorKind : int32_t { Nothing, Server, Quorum, Sets, Routers, Chain, Gather };
struct CrustaceanCursor {
	CrustaceanCursorKind kind;
	int32_t generation, best, server, parallel, withTags, collectTags, discardPopped;
	Version begin, end;
	CrustaceanIndexes parts;
	const Version* ends;
	size_t endCount;
	CrustaceanTag tag;
};
struct CrustaceanViewer {
	UID id;
	void* context;
	void (*open)(void* context, const CrustaceanCursor*);
};
struct CrustaceanFormerTag {
	Version until;
	CrustaceanTag tag;
};
extern "C" {
void crustacean_peek_tags(const CrustaceanQuorumHistory*,
                          CrustaceanViewer,
                          CrustaceanTags,
                          Version begin,
                          Version last,
                          int32_t parallel);
int32_t crustacean_peek_region(const CrustaceanQuorumHistory*,
                               CrustaceanViewer,
                               CrustaceanTag,
                               Version begin,
                               Version end,
                               int8_t region,
                               int32_t quorum);
void crustacean_peek_transaction_state(const CrustaceanQuorumHistory*,
                                       CrustaceanViewer,
                                       Version begin,
                                       int8_t region,
                                       Version regionEnd,
                                       int32_t discardPopped);
int32_t crustacean_peek_retagged(const CrustaceanQuorumHistory*,
                                 CrustaceanViewer,
                                 CrustaceanTag,
                                 Version begin,
                                 const CrustaceanFormerTag*,
                                 size_t count);
void crustacean_peek_for_worker(const CrustaceanQuorumHistory*,
                                CrustaceanViewer,
                                CrustaceanTag,
                                Version begin,
                                int32_t satellite);
}

class CrustaceanPeek : NonCopyable {
public:
	using Cursor = Reference<ILogSystem::IPeekCursor>;

	CrustaceanPeek(TagPartitionedLogSystem const& system, UID id);

	Cursor tags(VectorRef<Tag> tags, Version begin, Optional<Version> last, bool parallel);
	Cursor region(Tag tag, Version begin, Version end, int8_t region, bool quorum);
	Cursor transactionState(Version begin, int8_t region, Version regionEnd, bool discardPopped);
	Cursor retagged(Tag tag, Version begin, std::vector<std::pair<Version, Tag>> const& former);
	Cursor forWorker(Tag tag, Version begin, bool satellite);

private:
	CrustaceanViewer viewer();
	Cursor opened(int32_t succeeded);
	Cursor open(CrustaceanCursor const&) const;

	TagPartitionedLogSystem const& system;
	const UID id;
	const CrustaceanHistoryView history;
	std::vector<Cursor> cursors;
};
