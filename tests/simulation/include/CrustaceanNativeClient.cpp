#include "CrustaceanNativeClient.h"

static_assert(sizeof(int) == sizeof(int32_t));

namespace {
using Answers = CrustaceanCollector<CrustaceanKey>;

class Question {
public:
	template <class T>
	Question& add(const T& field) {
		writer << field;
		return *this;
	}
	Question& add(const KeySelectorRef& selector) {
		return add(selector.getKey()).add(selector.orEqual).add(int32_t(selector.offset));
	}
	Question& add(const GetRangeLimits& limits) { return add(limits.rows).add(limits.minRows).add(limits.bytes); }
	Question& add(const KeyRangeRef& range) { return add(range.begin).add(range.end); }
	Question& add(const CrustaceanRangeReply& reply) {
		return add(reply.rows).add(reply.bytes).add(reply.first).add(reply.last).add(reply.more);
	}
	template <class Ask>
	auto ask(Ask ask) {
		const Value question = writer.toValue();
		return ask(toCrustacean(question));
	}

private:
	BinaryWriter writer{ AssumeVersion(currentProtocolVersion()) };
};

class Answer {
public:
	template <class Ask>
	explicit Answer(Ask ask) : contents(collect(ask)), reader(contents, AssumeVersion(currentProtocolVersion())) {}

	template <class T>
	T take() {
		T field;
		reader >> field;
		return field;
	}
	Key key() { return Key(take<Value>()); }
	KeySelector selector() {
		const Key anchor = key();
		const bool orEqual = take<bool>();
		return KeySelector(KeySelectorRef(anchor, orEqual, take<int32_t>()), anchor.arena());
	}
	std::pair<Key, Key> pair() {
		const Key first = key(), second = key();
		return { first, second };
	}
	KeyRange range() {
		const auto [begin, end] = pair();
		return KeyRange(KeyRangeRef(begin, end));
	}
	CrustaceanSought sought() {
		CrustaceanSought sought;
		sought.key = key();
		sought.backward = Reverse{ take<bool>() };
		return sought;
	}
	CrustaceanRangeAsk ask() {
		CrustaceanRangeAsk ask;
		ask.begin = selector();
		ask.end = selector();
		ask.limit = take<int32_t>();
		ask.limitBytes = take<int32_t>();
		return ask;
	}

private:
	template <class Ask>
	static Value collect(Ask ask) {
		Value answer;
		ask(Answers{ &answer, [](void* answer, CrustaceanKey text) {
			            *static_cast<Value*>(answer) = Value(toRef(text));
		            } });
		return answer;
	}

	Value contents;
	BinaryReader reader;
};

LocationInfo* toPlace(void* place) {
	return static_cast<LocationInfo*>(place);
}

KeyRangeLocationInfo toLocated(const CrustaceanLocated& located) {
	return KeyRangeLocationInfo(KeyRange(KeyRangeRef(toRef(located.begin), toRef(located.end))),
	                            CrustaceanPlace::addRef(toPlace(located.place)));
}

CrustaceanReviser toReviser(CrustaceanClientRevision& revision) {
	return { &revision, [](void* revision, void* place) -> void* {
		        return (*static_cast<CrustaceanClientRevision*>(revision))(CrustaceanPlace::addRef(toPlace(place)))
		            .extractPtr();
	        } };
}
} // namespace

extern "C" {
void crustacean_place_retain(void* place) {
	toPlace(place)->addref();
}
void crustacean_place_release(void* place) {
	toPlace(place)->delref();
}
}

Optional<KeyRangeLocationInfo> CrustaceanClientLocations::find(KeyRef tenant, KeyRef key, bool before) const {
	Optional<KeyRangeLocationInfo> found;
	crustacean_chart_find(client,
	                      toCrustacean(tenant),
	                      toCrustacean(key),
	                      before,
	                      { &found, [](void* found, CrustaceanLocated located) {
		                       *static_cast<Optional<KeyRangeLocationInfo>*>(found) = toLocated(located);
	                       } });
	return found;
}

std::vector<KeyRangeLocationInfo> CrustaceanClientLocations::between(KeyRef tenant,
                                                               KeyRangeRef range,
                                                               int limit,
                                                               bool reverse) const {
	std::vector<KeyRangeLocationInfo> found;
	crustacean_chart_between(client,
	                         toCrustacean(tenant),
	                         toCrustacean(range.begin),
	                         toCrustacean(range.end),
	                         limit,
	                         reverse,
	                         { &found, [](void* found, CrustaceanLocated located) {
		                          static_cast<std::vector<KeyRangeLocationInfo>*>(found)->push_back(toLocated(located));
	                          } });
	return found;
}

void CrustaceanClientLocations::insert(KeyRangeRef range, const CrustaceanPlace& place) {
	crustacean_chart_insert(client, toCrustacean(range.begin), toCrustacean(range.end), place.getPtr());
}

void CrustaceanClientLocations::forget(KeyRef tenant, KeyRef key, bool before) {
	crustacean_chart_forget(client, toCrustacean(tenant), toCrustacean(key), before);
}

void CrustaceanClientLocations::forget(KeyRef tenant, KeyRangeRef range) {
	crustacean_chart_forget_between(client, toCrustacean(tenant), toCrustacean(range.begin), toCrustacean(range.end));
}

void CrustaceanClientLocations::revise(CrustaceanClientRevision revision) {
	crustacean_chart_revise(client, toReviser(revision));
}

void CrustaceanClientLocations::revise(KeyRangeRef range, CrustaceanClientRevision revision) {
	crustacean_chart_revise_between(client, toCrustacean(range.begin), toCrustacean(range.end), toReviser(revision));
}

bool CrustaceanClientLocations::wantsRefresh(const Endpoint& endpoint, bool failed) {
	const Value name =
	    BinaryWriter::toValue(endpoint.token, AssumeVersion(currentProtocolVersion()))
	        .withPrefix(BinaryWriter::toValue(endpoint.getPrimaryAddress(), AssumeVersion(currentProtocolVersion())));
	return crustacean_absence_judge(client,
	                                toCrustacean(name),
	                                failed,
	                                { now(),
	                                  CLIENT_KNOBS->LOCATION_CACHE_ENDPOINT_FAILURE_GRACE_PERIOD,
	                                  CLIENT_KNOBS->LOCATION_CACHE_FAILED_ENDPOINT_RETRY_INTERVAL });
}

double crustaceanBackoff(double delay, bool overloaded) {
	return crustacean_backoff_next(delay,
	                               overloaded,
	                               { CLIENT_KNOBS->DEFAULT_BACKOFF,
	                                 CLIENT_KNOBS->BACKOFF_GROWTH_RATE,
	                                 CLIENT_KNOBS->RESOURCE_CONSTRAINED_MAX_BACKOFF });
}

static CrustaceanThrottlePolicy throttlePolicy() {
	return { now(), CLIENT_KNOBS->TAG_THROTTLE_SMOOTHING_WINDOW, CLIENT_KNOBS->TAG_THROTTLE_RECHECK_INTERVAL };
}

static std::vector<CrustaceanKey> toTags(const TagSet& tags) {
	std::vector<CrustaceanKey> names;
	names.reserve(tags.size());
	for (const auto& tag : tags) {
		names.push_back(toCrustacean(tag));
	}
	return names;
}

void CrustaceanClientLocations::learnThrottle(TransactionPriority priority,
                                        TransactionTagRef tag,
                                        Optional<ClientTagThrottleLimits> limits) {
	const auto limit = limits.orDefault(ClientTagThrottleLimits());
	crustacean_throttle_learn(client,
	                          int32_t(priority),
	                          toCrustacean(tag),
	                          { limits.present(), limit.tpsRate, limit.expiration },
	                          throttlePolicy());
}

bool CrustaceanClientLocations::throttlesRequest(TransactionPriority priority, const TagSet& tags) {
	const auto names = toTags(tags);
	return crustacean_throttle_before_request(
	    client, int32_t(priority), { names.data(), names.size() }, throttlePolicy());
}

bool CrustaceanClientLocations::throttlesReply(TransactionPriority priority, const TagSet& tags) {
	const auto names = toTags(tags);
	return crustacean_throttle_after_reply(
	    client, int32_t(priority), { names.data(), names.size() }, throttlePolicy());
}

double CrustaceanClientLocations::throttlePause(TransactionPriority priority, const TagSet& tags, double shortest) const {
	const auto names = toTags(tags);
	return crustacean_throttle_pause(
	    client, int32_t(priority), { names.data(), names.size() }, shortest, throttlePolicy());
}

double crustaceanNextPause(double pause, int code, double longest) {
	return crustacean_pause_next(
	    pause, code, { CLIENT_KNOBS->BACKOFF_GROWTH_RATE, longest, CLIENT_KNOBS->RESOURCE_CONSTRAINED_MAX_BACKOFF });
}

static CrustaceanTariff tariff() {
	return { uint64_t(CLIENT_KNOBS->TAG_THROTTLING_PAGE_SIZE),
		     CLIENT_KNOBS->GLOBAL_TAG_THROTTLING_RW_FUNGIBILITY_RATIO,
		     uint64_t(CLIENT_KNOBS->COMMIT_SAMPLE_COST),
		     CLIENT_KNOBS->INCOMPLETE_SHARD_PLUS };
}

uint64_t crustaceanClearCost(size_t shards, double middleShard) {
	return crustacean_clear_cost(tariff(), shards, middleShard);
}

void crustaceanSampleClears(ClientTrCommitCostEstimation& estimation) {
	std::vector<CrustaceanClear> clears;
	clears.reserve(estimation.clearIdxCosts.size());
	for (const auto& [index, cost] : estimation.clearIdxCosts) {
		clears.push_back({ index, cost });
	}
	estimation.clearIdxCosts.clear();
	crustacean_clears_sampled(tariff(),
	                          { clears.data(), clears.size() },
	                          estimation.writeCosts,
	                          [] { return deterministicRandom()->random01(); },
	                          { &estimation, [](void* estimation, CrustaceanClear clear) {
		                           static_cast<ClientTrCommitCostEstimation*>(estimation)
		                               ->clearIdxCosts.emplace_back(clear.index, clear.cost);
	                           } });
}

CrustaceanJourney::CrustaceanJourney(const KeySelectorRef& begin,
                                     const KeySelectorRef& end,
                                     const GetRangeLimits& limits,
                                     bool reverse) {
	int32_t opening = 0;
	travel.reset(Question().add(begin).add(end).add(limits).add(reverse).ask(
	    [&](CrustaceanKey question) { return crustacean_journey_open(question, &opening); }));
	ASSERT(travel);
	atStart = opening;
}

static CrustaceanWatched toWatched(const WatchParameters& watch) {
	return { watch.value.present(),
		     toCrustacean(watch.value.present() ? StringRef(watch.value.get()) : StringRef()),
		     watch.version };
}

CrustaceanMeeting crustaceanMeet(const WatchParameters& asked, const WatchParameters* held) {
	const auto watch = toWatched(asked);
	const auto other = held ? toWatched(*held) : CrustaceanWatched{};
	return crustacean_watch_meet(&watch, held ? &other : nullptr);
}

CrustaceanClientPursuit crustaceanPursue(const KeySelectorRef& selector, bool replied) {
	return Question().add(selector).ask([&](CrustaceanKey question) {
		Answer answer([&](Answers answers) { crustacean_selector_pursue(question, replied, answers); });
		const bool found = answer.take<bool>();
		return CrustaceanClientPursuit{ found, answer.selector() };
	});
}

Optional<CrustaceanSought> CrustaceanJourney::course() const {
	Answer answer([&](Answers answers) { crustacean_journey_course(travel.get(), answers); });
	return answer.take<bool>() ? Optional<CrustaceanSought>(answer.sought()) : Optional<CrustaceanSought>();
}

std::pair<Key, Key> CrustaceanJourney::standing() const {
	return Answer([&](Answers answers) { crustacean_journey_standing(travel.get(), answers); }).pair();
}

CrustaceanRangeAsk CrustaceanJourney::ask(const KeyRangeRef& shard) {
	return Question().add(shard).ask([&](CrustaceanKey question) {
		return Answer([&](Answers answers) {
			       crustacean_journey_ask(travel.get(), question, CLIENT_KNOBS->REPLY_BYTE_LIMIT, answers);
		       })
		    .ask();
	});
}

CrustaceanRangeStage CrustaceanJourney::digest(const CrustaceanRangeReply& reply) {
	return Question().add(reply).ask([&](CrustaceanKey question) {
		Answer answer([&](Answers answers) { crustacean_journey_digest(travel.get(), question, answers); });
		const int32_t kind = answer.take<int32_t>();
		ASSERT(kind >= CrustaceanRangeStage::Continue);
		CrustaceanRangeStage stage;
		stage.kind = CrustaceanRangeStage::Kind(kind);
		stage.atOnce = answer.take<bool>();
		stage.more = answer.take<bool>();
		if (answer.take<bool>()) {
			stage.through = answer.key();
		}
		return stage;
	});
}

CrustaceanRangeRecourse CrustaceanJourney::recourse(const Error& error) const {
	Answer answer([&](Answers answers) { crustacean_journey_recourse(travel.get(), error.code(), answers); });
	CrustaceanRangeRecourse recourse;
	recourse.kind = CrustaceanRangeRecourse::Kind(answer.take<int32_t>());
	recourse.sought = answer.sought();
	return recourse;
}

CrustaceanExactRead::CrustaceanExactRead(const KeyRangeRef& keys, const GetRangeLimits& limits, bool reverse)
  : survey(Question().add(keys).add(limits).add(reverse).ask(crustacean_exact_open)) {}

KeyRange CrustaceanExactRead::keys() const {
	return Answer([&](Answers answers) { crustacean_exact_keys(survey.get(), answers); }).range();
}

KeyRange CrustaceanExactRead::shard() const {
	return Answer([&](Answers answers) { crustacean_exact_shard(survey.get(), answers); }).range();
}

void CrustaceanExactRead::enter(const std::vector<KeyRangeLocationInfo>& locations) {
	ASSERT(locations.size());
	Question question;
	question.add(int32_t(locations.size()));
	for (const auto& location : locations) {
		question.add(static_cast<const KeyRangeRef&>(location.range));
	}
	question.ask([&](CrustaceanKey shards) { crustacean_exact_enter(survey.get(), shards); });
}

CrustaceanRangeAsk CrustaceanExactRead::ask() const {
	return Answer([&](Answers answers) {
		       crustacean_exact_ask(survey.get(), CLIENT_KNOBS->REPLY_BYTE_LIMIT, answers);
	       })
	    .ask();
}

CrustaceanExactRead::Leg CrustaceanExactRead::digest(const CrustaceanRangeReply& reply) {
	const int32_t leg = Question().add(reply).ask(
	    [&](CrustaceanKey question) { return crustacean_exact_digest(survey.get(), question); });
	ASSERT(leg >= 0);
	return Leg(leg);
}

std::pair<Key, Key> crustaceanConflict(const KeySelectorRef& begin,
                            const KeySelectorRef& end,
                            const GetRangeLimits& limits,
                            bool reverse,
                            const CrustaceanRangeReply& result,
                            bool toBegin,
                            bool toEnd) {
	return Question().add(begin).add(end).add(limits).add(reverse).add(result).add(toBegin).add(toEnd).ask(
	    [&](CrustaceanKey question) {
		    return Answer([&](Answers answers) { crustacean_range_conflict(question, answers); }).pair();
	    });
}
