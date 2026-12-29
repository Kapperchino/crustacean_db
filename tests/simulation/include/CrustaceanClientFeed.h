#pragma once
#include "CrustaceanBytes.h"
#include "fdbclient/DatabaseContext.h"
#include <memory>

struct CrustaceanFeedChecking;

enum class CrustaceanFeedSide : int32_t { Storage, Test };
enum class CrustaceanFeedRecording : int32_t { Create, Continue, Restart, Decline };

struct CrustaceanFeedBatch {
	int64_t version;
	int32_t content;
	int64_t rollback;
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
void crustacean_feed_check_complete(CrustaceanFeedChecking*);
int32_t crustacean_feed_check_is_complete(const CrustaceanFeedChecking*);

size_t crustacean_feed_unsaved(CrustaceanItems<int64_t> versions, int64_t latest);
CrustaceanClientFeedExtent crustacean_feed_wanted(CrustaceanItems<int64_t> versions, int64_t begin, int64_t end);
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
	void complete() { crustacean_feed_check_complete(checking.get()); }
	bool isComplete() const { return crustacean_feed_check_is_complete(checking.get()); }
	CrustaceanFeedChecking* get() const { return checking.get(); }

private:
	std::shared_ptr<CrustaceanFeedChecking> checking;
};

CrustaceanFeedCached crustaceanFeedCached(const Reference<ChangeFeedCacheData>&);
size_t crustaceanFeedUnsaved(const VectorRef<MutationsAndVersionRef>&, Version latest);
CrustaceanClientFeedExtent crustaceanFeedWanted(const VectorRef<MutationsAndVersionRef>&, Version begin, Version end);
std::vector<CrustaceanFeedStretch> crustaceanFeedStretches(const std::vector<KeyRangeLocationInfo>&);
Version crustaceanLowestFeedVersion(const std::vector<CrustaceanFeedFollower>&, double grace);
