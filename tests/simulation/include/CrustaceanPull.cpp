#include "CrustaceanPull.h"

Version CrustaceanLogCursor::nextArrival(CrustaceanBuffer* messages) {
	Version arrived = cursor->hasMessage() ? version() : invalidVersion;
	ASSERT(arrived == invalidVersion || arrived > latest);
	for (; cursor->hasMessage() && version() == arrived; cursor->nextMessage()) {
		crustacean_buffer_append(messages, toCrustacean(cursor->getMessageWithTags()));
	}
	latest = std::max(latest, arrived);
	return arrived;
}

CrustaceanLogCursor* CrustaceanSource::peek(Version begin, Optional<Version> end) {
	Reference<ILogSystem> current = logSystem->get();
	const bool parallel = fetching == CrustaceanFetching::Parallel;
	CrustaceanLogCursor* cursor =
	    current ? new CrustaceanLogCursor(current->peek(id, begin, end, tags, parallel)) : nullptr;
	change = logSystem->onChange();
	return cursor;
}

extern "C" {
CrustaceanOperation* crustacean_source_changed(CrustaceanSource* source) {
	return crustaceanOperation([=]() { return source->changed(); });
}
CrustaceanOutcome crustacean_source_peek(CrustaceanSource* source, Version begin, Version end) {
	return crustaceanOutcome([=]() {
		return reinterpret_cast<uint64_t>(
		    source->peek(begin, end == invalidVersion ? Optional<Version>() : Optional<Version>(end)));
	});
}
void crustacean_source_destroy(CrustaceanSource* source) {
	delete source;
}

CrustaceanOperation* crustacean_cursor_more(CrustaceanLogCursor* cursor) {
	return crustaceanOperation([=]() { return cursor->more(); });
}
CrustaceanOutcome crustacean_cursor_next_arrival(CrustaceanLogCursor* cursor, CrustaceanBuffer* messages) {
	return crustaceanOutcome([=]() { return cursor->nextArrival(messages); });
}
Version crustacean_cursor_version(CrustaceanLogCursor* cursor) {
	return cursor->version();
}
Version crustacean_cursor_popped(CrustaceanLogCursor* cursor) {
	return cursor->popped();
}
Version crustacean_cursor_least_known_committed(CrustaceanLogCursor* cursor) {
	return cursor->leastKnownCommitted();
}
void crustacean_cursor_destroy(CrustaceanLogCursor* cursor) {
	delete cursor;
}
}
