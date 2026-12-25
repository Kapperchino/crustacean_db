#include "CrustaceanPeek.h"
#include "fdbserver/TagPartitionedLogSystem.actor.h"

CrustaceanPeek::CrustaceanPeek(TagPartitionedLogSystem const& system, UID id)
  : system(system), id(id), history(system) {}

CrustaceanViewer CrustaceanPeek::viewer() {
	return { id, this, [](void* context, const CrustaceanCursor* cursor) {
		        auto peek = static_cast<CrustaceanPeek*>(context);
		        peek->cursors.push_back(peek->open(*cursor));
	        } };
}

CrustaceanPeek::Cursor CrustaceanPeek::open(CrustaceanCursor const& cursor) const {
	const Tag tag = cursor.tag.decoded();
	auto const& logs = cursor.generation ? system.oldLogData[cursor.generation - 1].tLogs : system.tLogs;
	std::vector<Reference<LogSet>> chosen;
	std::vector<Cursor> parts;
	if (cursor.kind == CrustaceanCursorKind::Chain || cursor.kind == CrustaceanCursorKind::Gather) {
		for (size_t part = 0; part < cursor.parts.count; part++) {
			parts.push_back(cursors[cursor.parts.first[part]]);
		}
	} else {
		for (size_t part = 0; part < cursor.parts.count; part++) {
			chosen.push_back(logs[cursor.parts.first[part]]);
		}
	}
	switch (cursor.kind) {
	case CrustaceanCursorKind::Nothing:
		return makeReference<ILogSystem::ServerPeekCursor>(Reference<AsyncVar<OptionalInterface<TLogInterface>>>(),
		                                                   tag,
		                                                   cursor.begin,
		                                                   cursor.end,
		                                                   false,
		                                                   cursor.parallel);
	case CrustaceanCursorKind::Server:
		return makeReference<ILogSystem::ServerPeekCursor>(
		    chosen[0]->logServers[cursor.server], tag, cursor.begin, cursor.end, false, cursor.parallel);
	case CrustaceanCursorKind::Quorum:
		return makeReference<ILogSystem::MergedPeekCursor>(chosen[0]->logServers,
		                                                   cursor.server,
		                                                   chosen[0]->logServers.size() + 1 -
		                                                       chosen[0]->tLogReplicationFactor,
		                                                   tag,
		                                                   cursor.begin,
		                                                   cursor.end,
		                                                   cursor.parallel,
		                                                   chosen[0]->tLogLocalities,
		                                                   chosen[0]->tLogPolicy,
		                                                   chosen[0]->tLogReplicationFactor);
	case CrustaceanCursorKind::Sets:
		return makeReference<ILogSystem::SetPeekCursor>(
		    chosen, cursor.best, cursor.server, tag, cursor.begin, cursor.end, cursor.parallel);
	case CrustaceanCursorKind::Routers:
		return makeReference<ILogSystem::BufferedCursor>(
		    chosen[0]->logRouters, tag, cursor.begin, cursor.end, cursor.parallel);
	case CrustaceanCursorKind::Chain:
		return makeReference<ILogSystem::MultiCursor>(
		    parts, std::vector<LogMessageVersion>(cursor.ends, cursor.ends + cursor.endCount));
	case CrustaceanCursorKind::Gather:
		return makeReference<ILogSystem::BufferedCursor>(
		    parts, cursor.begin, cursor.end, cursor.withTags, cursor.collectTags, cursor.discardPopped);
	}
	UNREACHABLE();
}

CrustaceanPeek::Cursor CrustaceanPeek::opened(int32_t succeeded) {
	if (!succeeded) {
		throw worker_removed();
	}
	return cursors.back();
}

CrustaceanPeek::Cursor CrustaceanPeek::tags(VectorRef<Tag> tags, Version begin, Optional<Version> last, bool parallel) {
	crustacean_peek_tags(history.get(),
	                     viewer(),
	                     { tags.begin(), size_t(tags.size()) },
	                     begin,
	                     last.orDefault(invalidVersion),
	                     parallel);
	return opened(true);
}

CrustaceanPeek::Cursor CrustaceanPeek::region(Tag tag, Version begin, Version end, int8_t region, bool quorum) {
	return opened(
	    crustacean_peek_region(history.get(), viewer(), CrustaceanTag::from(tag), begin, end, region, quorum));
}

CrustaceanPeek::Cursor CrustaceanPeek::transactionState(Version begin,
                                                        int8_t region,
                                                        Version regionEnd,
                                                        bool discardPopped) {
	crustacean_peek_transaction_state(history.get(), viewer(), begin, region, regionEnd, discardPopped);
	return opened(true);
}

CrustaceanPeek::Cursor CrustaceanPeek::retagged(Tag tag,
                                                Version begin,
                                                std::vector<std::pair<Version, Tag>> const& former) {
	std::vector<CrustaceanFormerTag> tags;
	for (auto const& [until, formerTag] : former) {
		tags.push_back({ until, CrustaceanTag::from(formerTag) });
	}
	return opened(
	    crustacean_peek_retagged(history.get(), viewer(), CrustaceanTag::from(tag), begin, tags.data(), tags.size()));
}

CrustaceanPeek::Cursor CrustaceanPeek::forWorker(Tag tag, Version begin, bool satellite) {
	crustacean_peek_for_worker(history.get(), viewer(), CrustaceanTag::from(tag), begin, satellite);
	return opened(true);
}
