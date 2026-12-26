#pragma once
#include "CrustaceanMetadata.h"
#include "fdbclient/DatabaseContext.h"
#include <functional>
#include <memory>

struct CrustaceanNativeClient;
struct CrustaceanTravel;
struct CrustaceanSurveying;

struct CrustaceanLocated {
	CrustaceanKey begin, end;
	void* place;
};

struct CrustaceanReviser {
	void* context;
	void* (*revise)(void* context, void* place);
};

struct CrustaceanRefreshPolicy {
	double now, grace, interval;
};

struct CrustaceanBackoffPolicy {
	double first, growth, longest;
};

struct CrustaceanThrottlePolicy {
	double now, window, recheckInterval;
};

struct CrustaceanThrottleLimit {
	int32_t limited;
	double rate, expiration;
};

struct CrustaceanClientTags {
	const CrustaceanKey* first;
	size_t count;
};

struct CrustaceanRetreat {
	enum Kind : int32_t { Surrender, Misused, BackOff, Pause };
	enum Setback : int32_t {
		Uncounted,
		Conflict,
		Uncertain,
		Constrained,
		Behind,
		Throttled,
		ThrottledByProxy,
		TooOld,
		TooNew
	};
	Kind kind;
	Setback setback;
};

enum class CrustaceanCommitFailure : int32_t { Uncertain, Expected, Unexpected };

struct CrustaceanGrowth {
	double factor, longest, longestWhenConstrained;
};

struct CrustaceanTariff {
	uint64_t page;
	double writesPerRead;
	uint64_t sample;
	int64_t partialShard;
};

struct CrustaceanClear {
	int32_t index;
	uint64_t cost;
};

struct CrustaceanKnownVersion {
	int64_t version;
	double confirmed;
};

struct CrustaceanClientContact {
	double confirmed, contacted, delay;
};

struct CrustaceanWatched {
	int32_t present;
	CrustaceanKey value;
	int64_t version;
};

enum class CrustaceanMeeting : int32_t { Start, Join, JoinAsNewest, Replace, Compare, AlreadyChanged };
enum class CrustaceanWatchTrouble : int32_t { Moved, Overloaded, TimedOut, Fatal };
enum class CrustaceanWatchOutcome : int32_t { Deliver, Discard, AskAgain };

struct CrustaceanClears {
	const CrustaceanClear* first;
	size_t count;
};

extern "C" {
CrustaceanNativeClient* crustacean_native_client_open();
void crustacean_native_client_close(CrustaceanNativeClient*);
int32_t crustacean_chart_size(const CrustaceanNativeClient*);
void crustacean_chart_find(const CrustaceanNativeClient*,
                           CrustaceanKey tenant,
                           CrustaceanKey key,
                           int32_t before,
                           CrustaceanCollector<CrustaceanLocated>);
void crustacean_chart_between(const CrustaceanNativeClient*,
                              CrustaceanKey tenant,
                              CrustaceanKey begin,
                              CrustaceanKey end,
                              int32_t limit,
                              int32_t reverse,
                              CrustaceanCollector<CrustaceanLocated>);
void crustacean_chart_insert(CrustaceanNativeClient*, CrustaceanKey begin, CrustaceanKey end, void* place);
void crustacean_chart_evict(CrustaceanNativeClient*, int32_t index);
void crustacean_chart_forget(CrustaceanNativeClient*, CrustaceanKey tenant, CrustaceanKey key, int32_t before);
void crustacean_chart_forget_between(CrustaceanNativeClient*,
                                     CrustaceanKey tenant,
                                     CrustaceanKey begin,
                                     CrustaceanKey end);
void crustacean_chart_revise(CrustaceanNativeClient*, CrustaceanReviser);
void crustacean_chart_revise_between(CrustaceanNativeClient*,
                                     CrustaceanKey begin,
                                     CrustaceanKey end,
                                     CrustaceanReviser);
int32_t crustacean_absence_judge(CrustaceanNativeClient*,
                                 CrustaceanKey endpoint,
                                 int32_t failed,
                                 CrustaceanRefreshPolicy);
double crustacean_backoff_next(double delay, int32_t overloaded, CrustaceanBackoffPolicy);

void crustacean_throttle_learn(CrustaceanNativeClient*,
                               int32_t priority,
                               CrustaceanKey tag,
                               CrustaceanThrottleLimit,
                               CrustaceanThrottlePolicy);
int32_t crustacean_throttle_before_request(CrustaceanNativeClient*,
                                           int32_t priority,
                                           CrustaceanClientTags,
                                           CrustaceanThrottlePolicy);
int32_t crustacean_throttle_after_reply(CrustaceanNativeClient*,
                                        int32_t priority,
                                        CrustaceanClientTags,
                                        CrustaceanThrottlePolicy);
double crustacean_throttle_pause(const CrustaceanNativeClient*,
                                 int32_t priority,
                                 CrustaceanClientTags,
                                 double shortest,
                                 CrustaceanThrottlePolicy);
CrustaceanRetreat crustacean_retreat(int32_t code);
CrustaceanCommitFailure crustacean_commit_failure(int32_t code);
double crustacean_pause_next(double pause, int32_t code, CrustaceanGrowth);
uint64_t crustacean_clear_cost(CrustaceanTariff, size_t shards, double middleShard);
void crustacean_clears_sampled(CrustaceanTariff,
                               CrustaceanClears,
                               uint64_t total,
                               double (*chance)(),
                               CrustaceanCollector<CrustaceanClear>);

CrustaceanMeeting crustacean_watch_meet(const CrustaceanWatched* asked, const CrustaceanWatched* held);
CrustaceanWatchTrouble crustacean_watch_trouble(int32_t code);
CrustaceanWatchOutcome crustacean_watch_replied(int64_t replied, int64_t held, int32_t watchers);
CrustaceanWatchOutcome crustacean_watch_failed(int32_t code, int32_t watchers);
int32_t crustacean_batch_is_full(size_t requests, size_t mostRequests);
double crustacean_batch_wait(double wait, double latency, double longest);
int32_t crustacean_strain_has_cooled_down(int32_t priority, double last, double cooldown, double now);
void crustacean_known_version_learn(CrustaceanKnownVersion*, int64_t version, double asked);
int32_t crustacean_known_version_is_fresh(CrustaceanKnownVersion, double longestLag, double now);
double crustacean_version_upkeep(CrustaceanClientContact, double longestLag, double longestSilence, double now);
void crustacean_selector_pursue(CrustaceanKey question, int32_t replied, CrustaceanCollector<CrustaceanKey>);

CrustaceanTravel* crustacean_journey_open(CrustaceanKey question, int32_t* atStart);
void crustacean_journey_close(CrustaceanTravel*);
void crustacean_journey_course(const CrustaceanTravel*, CrustaceanCollector<CrustaceanKey>);
void crustacean_journey_standing(const CrustaceanTravel*, CrustaceanCollector<CrustaceanKey>);
void crustacean_journey_ask(CrustaceanTravel*, CrustaceanKey question, int32_t most, CrustaceanCollector<CrustaceanKey>);
void crustacean_journey_digest(CrustaceanTravel*, CrustaceanKey question, CrustaceanCollector<CrustaceanKey>);
void crustacean_journey_recourse(const CrustaceanTravel*, int32_t code, CrustaceanCollector<CrustaceanKey>);
void crustacean_range_conflict(CrustaceanKey question, CrustaceanCollector<CrustaceanKey>);

CrustaceanSurveying* crustacean_exact_open(CrustaceanKey question);
void crustacean_exact_close(CrustaceanSurveying*);
void crustacean_exact_keys(const CrustaceanSurveying*, CrustaceanCollector<CrustaceanKey>);
void crustacean_exact_shard(const CrustaceanSurveying*, CrustaceanCollector<CrustaceanKey>);
int32_t crustacean_exact_current(const CrustaceanSurveying*);
void crustacean_exact_enter(CrustaceanSurveying*, CrustaceanKey question);
void crustacean_exact_ask(const CrustaceanSurveying*, int32_t most, CrustaceanCollector<CrustaceanKey>);
int32_t crustacean_exact_digest(CrustaceanSurveying*, CrustaceanKey question);
int32_t crustacean_exact_repair(CrustaceanSurveying*, int32_t code);
}

using CrustaceanPlace = Reference<LocationInfo>;
using CrustaceanClientRevision = std::function<CrustaceanPlace(const CrustaceanPlace&)>;

class CrustaceanClientLocations {
public:
	CrustaceanClientLocations() : client(crustacean_native_client_open()) {}
	CrustaceanClientLocations(const CrustaceanClientLocations&) = delete;
	~CrustaceanClientLocations() { crustacean_native_client_close(client); }

	int size() const { return crustacean_chart_size(client); }
	Optional<KeyRangeLocationInfo> find(KeyRef tenant, KeyRef key, bool before) const;
	std::vector<KeyRangeLocationInfo> between(KeyRef tenant, KeyRangeRef range, int limit, bool reverse) const;
	void insert(KeyRangeRef range, const CrustaceanPlace&);
	void evict(int index) { crustacean_chart_evict(client, index); }
	void clear() { insert(allKeys, CrustaceanPlace()); }
	void forget(KeyRef tenant, KeyRef key, bool before);
	void forget(KeyRef tenant, KeyRangeRef range);
	void revise(CrustaceanClientRevision);
	void revise(KeyRangeRef range, CrustaceanClientRevision);
	bool wantsRefresh(const Endpoint&, bool failed);
	void learnThrottle(TransactionPriority, TransactionTagRef, Optional<ClientTagThrottleLimits>);
	bool throttlesRequest(TransactionPriority, const TagSet&);
	bool throttlesReply(TransactionPriority, const TagSet&);
	double throttlePause(TransactionPriority, const TagSet&, double shortest) const;

private:
	CrustaceanNativeClient* client;
};

double crustaceanBackoff(double delay, bool overloaded);
double crustaceanNextPause(double pause, int code, double longest);
uint64_t crustaceanClearCost(size_t shards, double middleShard);
void crustaceanSampleClears(ClientTrCommitCostEstimation&);

struct CrustaceanSought {
	Key key;
	Reverse backward = Reverse::False;
};

struct CrustaceanClientPursuit {
	bool found;
	KeySelector selector;
};

CrustaceanMeeting crustaceanMeet(const WatchParameters& asked, const WatchParameters* held);
CrustaceanClientPursuit crustaceanPursue(const KeySelectorRef&, bool replied);

struct CrustaceanRangeAsk {
	KeySelector begin, end;
	int limit, limitBytes;

	template <class Request>
	void fill(Request& request) const {
		request.begin = begin;
		request.arena.dependsOn(begin.arena());
		request.end = end;
		request.arena.dependsOn(end.arena());
		request.limit = limit;
		request.limitBytes = limitBytes;
	}
};

struct CrustaceanRangeReply {
	int rows, bytes;
	KeyRef first, last;
	bool more;

	template <class Row, VecSerStrategy strategy>
	CrustaceanRangeReply(const VectorRef<Row, strategy>& data, bool more)
	  : rows(data.size()), bytes((int)data.expectedSize() + (8 - (int)sizeof(Row)) * data.size()),
	    first(data.empty() ? KeyRef() : data.front().key), last(data.empty() ? KeyRef() : data.back().key), more(more) {}
};

struct CrustaceanRangeStage {
	enum Kind : int32_t { Continue, FallBack, Finish };
	Kind kind = Continue;
	bool atOnce = false, more = false;
	Optional<Key> through;

	template <class Result>
	void finish(Result& result) const {
		result.more = more;
		if (through.present()) {
			result.arena().dependsOn(through.get().arena());
			result.setReadThrough(through.get());
		}
	}
};

struct CrustaceanRangeRecourse {
	enum Kind : int32_t { Fail, FallBack, Retry };
	Kind kind = Fail;
	CrustaceanSought sought;
};

class CrustaceanJourney {
public:
	CrustaceanJourney() = default;
	CrustaceanJourney(const KeySelectorRef& begin, const KeySelectorRef& end, const GetRangeLimits&, bool reverse);

	bool startsAtBegin() const { return atStart; }
	Optional<CrustaceanSought> course() const;
	std::pair<Key, Key> standing() const;
	CrustaceanRangeAsk ask(const KeyRangeRef& shard);
	CrustaceanRangeStage digest(const CrustaceanRangeReply&);
	CrustaceanRangeRecourse recourse(const Error&) const;

private:
	struct Close {
		void operator()(CrustaceanTravel* travel) const { crustacean_journey_close(travel); }
	};
	std::unique_ptr<CrustaceanTravel, Close> travel;
	bool atStart = false;
};

class CrustaceanExactRead {
public:
	enum class Leg : int32_t { Ask, Locate, Finish, FinishWithMore };

	CrustaceanExactRead() = default;
	CrustaceanExactRead(const KeyRangeRef& keys, const GetRangeLimits&, bool reverse);

	KeyRange keys() const;
	KeyRange shard() const;
	int current() const { return crustacean_exact_current(survey.get()); }
	void enter(const std::vector<KeyRangeLocationInfo>&);
	CrustaceanRangeAsk ask() const;
	Leg digest(const CrustaceanRangeReply&);
	bool repairs(const Error& error) { return crustacean_exact_repair(survey.get(), error.code()); }

private:
	struct Close {
		void operator()(CrustaceanSurveying* survey) const { crustacean_exact_close(survey); }
	};
	std::unique_ptr<CrustaceanSurveying, Close> survey;
};

std::pair<Key, Key> crustaceanConflict(const KeySelectorRef& begin,
                            const KeySelectorRef& end,
                            const GetRangeLimits& limits,
                            bool reverse,
                            const CrustaceanRangeReply& result,
                            bool toBegin,
                            bool toEnd);
