#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanClientFeed.h"
#include "CrustaceanFlow.h"

enum class CrustaceanFeedContent : int32_t { Nothing, Mutations };
enum class CrustaceanFeedStore : int32_t { Absent, Present };
enum class CrustaceanFeedSupply : int32_t { Open, Exhausted, Ended };

struct CrustaceanFeedArrival {
	size_t batches, firstMutations;
	int64_t first, last, leastOfServer;
	int32_t isLatest;
};

struct CrustaceanFeedHead {
	int64_t version;
	size_t mutations;
};

struct CrustaceanFeedReadingSpan {
	int64_t originalBegin, begin, end;
};

struct CrustaceanFeedPage {
	size_t rows;
	CrustaceanFeedSupply supply;
};

struct CrustaceanFeedShipment {
	CrustaceanFeedContent sent;
	CrustaceanFeedSupply supply;
};

struct CrustaceanFeedDifference {
	int64_t storage, test, matches, lastMatch, popped;
};

class CrustaceanFeedPartDesk {
public:
	virtual ~CrustaceanFeedPartDesk() {}
	virtual CrustaceanOperation* hear() = 0;
	virtual CrustaceanFeedArrival arrival() = 0;
	virtual void adopt() = 0;
	virtual bool isQuiet() = 0;
	virtual bool isConsumed() = 0;
	virtual Future<Void> consumed() = 0;
	virtual void wish(Version) = 0;
	virtual CrustaceanFeedHead batch(size_t position) = 0;
	virtual void passOn(size_t position) = 0;
	virtual Version passEmpty() = 0;
	virtual void end(const Error&) = 0;
	virtual bool isCurrent() = 0;
	virtual void catchUp() = 0;
	virtual Version serverVersion() = 0;
	virtual Future<Void> serverReaches(Version) = 0;
	virtual void raiseServer(Version) = 0;
};

class CrustaceanFeedGatheringDesk {
public:
	virtual ~CrustaceanFeedGatheringDesk() {}
	virtual size_t streamCount() = 0;
	virtual Future<Void> failed() = 0;
	virtual CrustaceanOperation* hear(size_t stream) = 0;
	virtual bool isConsumed() = 0;
	virtual Future<Void> consumed() = 0;
	virtual Version returned() = 0;
	virtual void advance(Version) = 0;
	virtual Version next() = 0;
	virtual CrustaceanFeedContent unite(CrustaceanItems<size_t> streams, Version) = 0;
	virtual void deliver() = 0;
};

class CrustaceanFeedReaderDesk {
public:
	virtual ~CrustaceanFeedReaderDesk() {}
	virtual CrustaceanFeedStore store() = 0;
	virtual Future<Void> storeFilled() = 0;
	virtual Future<Void> learnPrefix() = 0;
	virtual CrustaceanFeedCached cached() = 0;
	virtual CrustaceanFeedReadingSpan reading() = 0;
	virtual Future<Void> load() = 0;
	virtual CrustaceanFeedPage page() = 0;
	virtual CrustaceanFeedShipment send(size_t row) = 0;
	virtual Future<Void> consumed() = 0;
	virtual void returnSent() = 0;
	virtual void step() = 0;
	virtual void record(CrustaceanFeedRecording) = 0;
	virtual Future<Void> follow() = 0;
	virtual void end(const Error&) = 0;
	virtual void retire() = 0;
};

class CrustaceanFeedTwinDesk {
public:
	virtual ~CrustaceanFeedTwinDesk() {}
	virtual CrustaceanFeedChecking* checking() = 0;
	virtual CrustaceanOperation* hearStorage() = 0;
	virtual CrustaceanOperation* hearTest() = 0;
	virtual void adoptTest() = 0;
	virtual void countTimeout() = 0;
	virtual void blame(CrustaceanFeedSide, const Error&) = 0;
	virtual void record(const CrustaceanFeedDifference&) = 0;
	virtual void complete() = 0;
};

Future<Void> crustaceanFollowFeedPart(CrustaceanFeedPartDesk*, Version begin, Version end);
Future<Void> crustaceanGatherFeed(CrustaceanFeedGatheringDesk*);
Future<Void> crustaceanReadFeed(CrustaceanFeedReaderDesk*);
Future<Void> crustaceanCompareFeeds(CrustaceanFeedTwinDesk*, double patience);
