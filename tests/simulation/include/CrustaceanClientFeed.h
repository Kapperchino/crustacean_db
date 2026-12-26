#pragma once
#include "CrustaceanBytes.h"
#include "fdbclient/DatabaseContext.h"
#include <memory>

struct CrustaceanFeedChecking;
struct CrustaceanFeedCursing;
struct CrustaceanFeedMerging;

enum class CrustaceanFeedSide : int32_t { Storage, Test };
enum class CrustaceanFeedOpening : int32_t { Popped, ReadDisk, Skip };
enum class CrustaceanFeedRecording : int32_t { Create, Continue, Restart, Decline };

struct CrustaceanFeedBatch {
	int64_t version;
	int32_t content;
	int64_t rollback;
};
struct CrustaceanFeedVerdict {
	int32_t differs;
	int64_t storage, test, matches, lastMatch, popped;
};
struct CrustaceanFeedCached {
	int32_t exists, active;
	int64_t version, latest, popped;
};
struct CrustaceanClientFeedExtent {
	size_t first, last;
	int32_t ends;
};
struct CrustaceanFeedStretch {
	size_t first, last;
};
struct CrustaceanFeedFollower {
	double created;
	int64_t version;
};

extern "C" {
CrustaceanFeedChecking* crustacean_feed_check_open(int64_t begin);
void crustacean_feed_check_close(CrustaceanFeedChecking*);
void crustacean_feed_check_pop(CrustaceanFeedChecking*, int64_t version);
int32_t crustacean_feed_check_wants(CrustaceanFeedChecking*, CrustaceanFeedBatch);
void crustacean_feed_check_add(CrustaceanFeedChecking*, CrustaceanFeedSide, int64_t version);
void crustacean_feed_check_end(CrustaceanFeedChecking*, CrustaceanFeedSide);
int32_t crustacean_feed_check_ended(CrustaceanFeedChecking*, CrustaceanFeedSide);
int32_t crustacean_feed_check_lacks(CrustaceanFeedChecking*, CrustaceanFeedSide);
int32_t crustacean_feed_check_awaits_test(const CrustaceanFeedChecking*);
void crustacean_feed_check_complete(CrustaceanFeedChecking*);
int32_t crustacean_feed_check_is_complete(const CrustaceanFeedChecking*);
CrustaceanFeedVerdict crustacean_feed_check_compare(CrustaceanFeedChecking*);

CrustaceanFeedCursing* crustacean_feed_cursor_open(int64_t begin, int64_t end);
void crustacean_feed_cursor_close(CrustaceanFeedCursing*);
int64_t crustacean_feed_cursor_next(const CrustaceanFeedCursing*);
int32_t crustacean_feed_cursor_finished(const CrustaceanFeedCursing*);
int32_t crustacean_feed_cursor_at_latest(const CrustaceanFeedCursing*);
void crustacean_feed_cursor_reach_latest(CrustaceanFeedCursing*);
int32_t crustacean_feed_cursor_greeting(const CrustaceanFeedCursing*,
                                        size_t batches,
                                        size_t firstMutations,
                                        int64_t first);
int32_t crustacean_feed_cursor_takes(const CrustaceanFeedCursing*, int64_t version);
void crustacean_feed_cursor_pass(CrustaceanFeedCursing*, int64_t version);
void crustacean_feed_cursor_pass_empty(CrustaceanFeedCursing*, int64_t sent, int64_t reached);
int64_t crustacean_feed_cursor_take_empty(CrustaceanFeedCursing*);

CrustaceanFeedMerging* crustacean_feed_merge_open();
void crustacean_feed_merge_close(CrustaceanFeedMerging*);
void crustacean_feed_merge_offer(CrustaceanFeedMerging*, size_t stream, int64_t version);
int64_t crustacean_feed_merge_round(CrustaceanFeedMerging*, CrustaceanCollector<size_t>);

CrustaceanFeedOpening crustacean_feed_opening(CrustaceanFeedCached, int64_t begin);
CrustaceanFeedRecording crustacean_feed_recording(CrustaceanFeedCached,
                                                  int64_t originalBegin,
                                                  int64_t begin,
                                                  int64_t end);
size_t crustacean_feed_unsaved(CrustaceanItems<int64_t> versions, int64_t latest);
CrustaceanClientFeedExtent crustacean_feed_wanted(CrustaceanItems<int64_t> versions, int64_t begin, int64_t end);
int32_t crustacean_feed_trouble(int32_t code);
double crustacean_feed_pause(int32_t code, int64_t lastBegin, int64_t begin, double previous, double shortest);
int32_t crustacean_feed_pop_falls_back(int32_t code);
void crustacean_feed_stretches(CrustaceanItems<CrustaceanItems<UID>> teams, CrustaceanCollector<CrustaceanFeedStretch>);
int32_t crustacean_feed_buffer(int32_t bytes, int32_t smallest, size_t streams);
int64_t crustacean_feed_lowest_version(CrustaceanItems<CrustaceanFeedFollower>, double now, double grace);
}

class CrustaceanFeedCheck {
public:
	CrustaceanFeedCheck() = default;
	explicit CrustaceanFeedCheck(Version begin)
	  : checking(crustacean_feed_check_open(begin), crustacean_feed_check_close) {}

	void pop(Version version) { crustacean_feed_check_pop(checking.get(), version); }
	bool wants(const MutationsAndVersionRef&);
	void add(CrustaceanFeedSide side, Version version) { crustacean_feed_check_add(checking.get(), side, version); }
	void end(CrustaceanFeedSide side) { crustacean_feed_check_end(checking.get(), side); }
	bool hasEnded(CrustaceanFeedSide side) const { return crustacean_feed_check_ended(checking.get(), side); }
	bool lacks(CrustaceanFeedSide side) const { return crustacean_feed_check_lacks(checking.get(), side); }
	bool awaitsTest() const { return crustacean_feed_check_awaits_test(checking.get()); }
	void complete() { crustacean_feed_check_complete(checking.get()); }
	bool isComplete() const { return crustacean_feed_check_is_complete(checking.get()); }
	CrustaceanFeedVerdict compare() { return crustacean_feed_check_compare(checking.get()); }

private:
	std::shared_ptr<CrustaceanFeedChecking> checking;
};

class CrustaceanFeedCursor {
public:
	CrustaceanFeedCursor() = default;
	CrustaceanFeedCursor(Version begin, Version end) : cursor(crustacean_feed_cursor_open(begin, end)) {}

	Version next() const { return crustacean_feed_cursor_next(cursor.get()); }
	bool isFinished() const { return crustacean_feed_cursor_finished(cursor.get()); }
	bool isAtLatest() const { return crustacean_feed_cursor_at_latest(cursor.get()); }
	void reachLatest() { crustacean_feed_cursor_reach_latest(cursor.get()); }
	bool isGreeting(const ChangeFeedStreamReply& reply) const {
		return crustacean_feed_cursor_greeting(cursor.get(),
		                                       reply.mutations.size(),
		                                       reply.mutations.front().mutations.size(),
		                                       reply.mutations.front().version);
	}
	bool takes(Version version) const { return crustacean_feed_cursor_takes(cursor.get(), version); }
	void pass(Version version) { crustacean_feed_cursor_pass(cursor.get(), version); }
	void passEmpty(Version sent, Version reached) { crustacean_feed_cursor_pass_empty(cursor.get(), sent, reached); }
	Version takeLastEmpty() { return crustacean_feed_cursor_take_empty(cursor.get()); }

private:
	struct Close {
		void operator()(CrustaceanFeedCursing* cursor) const { crustacean_feed_cursor_close(cursor); }
	};
	std::unique_ptr<CrustaceanFeedCursing, Close> cursor;
};

class CrustaceanFeedMerge {
public:
	CrustaceanFeedMerge() : merge(crustacean_feed_merge_open()) {}

	void offer(int stream, Version version) { crustacean_feed_merge_offer(merge.get(), stream, version); }
	Version nextRound(std::vector<int>& streams);

private:
	struct Close {
		void operator()(CrustaceanFeedMerging* merge) const { crustacean_feed_merge_close(merge); }
	};
	std::unique_ptr<CrustaceanFeedMerging, Close> merge;
};

CrustaceanFeedCached crustaceanFeedCached(const Reference<ChangeFeedCacheData>&);
size_t crustaceanFeedUnsaved(const VectorRef<MutationsAndVersionRef>&, Version latest);
CrustaceanClientFeedExtent crustaceanFeedWanted(const VectorRef<MutationsAndVersionRef>&, Version begin, Version end);
std::vector<CrustaceanFeedStretch> crustaceanFeedStretches(const std::vector<KeyRangeLocationInfo>&);
Version crustaceanLowestFeedVersion(const std::vector<CrustaceanFeedFollower>&, double grace);
