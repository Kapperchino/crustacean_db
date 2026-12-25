#pragma once

#include "CrustaceanLog.h"

struct CrustaceanBuffer;

class CrustaceanLogCursor : NonCopyable {
public:
	explicit CrustaceanLogCursor(Reference<ILogSystem::IPeekCursor> cursor) : cursor(cursor) {}
	Future<Void> more() { return cursor->getMore(TaskPriority::TLogCommit); }
	Version nextArrival(CrustaceanBuffer* messages);
	Version version() const { return cursor->version().version; }
	Version popped() const { return cursor->popped(); }
	Version leastKnownCommitted() const { return cursor->getMinKnownCommittedVersion(); }

private:
	Reference<ILogSystem::IPeekCursor> cursor;
	Version latest = 0;
};

enum class CrustaceanFetching { Parallel, Serial };

class CrustaceanSource : NonCopyable {
public:
	CrustaceanSource(Reference<AsyncVar<Reference<ILogSystem>>> logSystem,
	                 UID id,
	                 std::vector<Tag> tags,
	                 CrustaceanFetching fetching = CrustaceanFetching::Parallel)
	  : logSystem(logSystem), id(id), tags(tags), fetching(fetching), change(Void()) {}
	Future<Void> changed() const { return change; }
	CrustaceanLogCursor* peek(Version begin, Optional<Version> end);

private:
	Reference<AsyncVar<Reference<ILogSystem>>> logSystem;
	UID id;
	std::vector<Tag> tags;
	CrustaceanFetching fetching;
	Future<Void> change;
};

extern "C" {
void crustacean_buffer_append(CrustaceanBuffer*, CrustaceanKey bytes);
uint64_t crustacean_generation_pull(const CrustaceanGenerationHandle*,
                                    CrustaceanSource*,
                                    Version begin,
                                    Version end,
                                    int32_t poppedIsKnownCommitted,
                                    CrustaceanCompletion);
}
