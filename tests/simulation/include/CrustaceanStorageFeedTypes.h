#pragma once
#include <cstdint>

struct CrustaceanFeedExtent {
	int64_t begin, end;
};
struct CrustaceanFeedStamp {
	int64_t version, knownCommitted;
};
struct CrustaceanFeedQuery {
	CrustaceanFeedExtent extent;
	int64_t limit;
	uint32_t mode, latest, popped;
};
struct CrustaceanFeedSnapshot {
	CrustaceanFeedStamp latest;
	int64_t emptied, stored, fetched, durablyFetched, durable;
};
struct CrustaceanFeedRecorded {
	int64_t version, bytes;
	uint32_t present;
};
struct CrustaceanFeedRow {
	CrustaceanFeedStamp stamp;
	int64_t bytes;
	uint32_t kept;
};
struct CrustaceanFeedDescribed {
	int64_t created, stopped, described;
	uint32_t leaving, destroyed, present;
};
struct CrustaceanFeedPoppable {
	int64_t emptied, stored;
	uint32_t destroyed, present;
};
