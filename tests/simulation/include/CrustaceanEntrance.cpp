#include "CrustaceanEntrance.h"

struct CrustaceanForeseen {
	CrustaceanSpan possible;
	CrustaceanKey lowest;
};

struct CrustaceanSpokenStatement {
	CrustaceanKey label, error, message;
	int64_t readVersion, commitVersion;
	CrustaceanEnding ending;
};

struct CrustaceanSpokenRun {
	double silence, elapsed;
	int32_t retries;
	CrustaceanKey name, failure;
};

extern "C" {
CrustaceanOwnVerdict crustacean_own_caller_reads(const CrustaceanOwnCaller*);
CrustaceanOwnVerdict crustacean_own_caller_notes(const CrustaceanOwnCaller*);
CrustaceanOwnVerdict crustacean_own_caller_key(const CrustaceanOwnCaller*, CrustaceanKeyErrand, CrustaceanKey key);
CrustaceanOwnVerdict crustacean_own_caller_range(const CrustaceanOwnCaller*, CrustaceanRangeErrand, CrustaceanSpan);
CrustaceanOwnVerdict crustacean_own_caller_scan(const CrustaceanOwnCaller*, const CrustaceanReadQuery*);
CrustaceanOwnVerdict crustacean_own_caller_scan_mapped(const CrustaceanOwnCaller*,
                                                       const CrustaceanReadQuery*,
                                                       CrustaceanOwnIsolation);
CrustaceanOwnVerdict crustacean_own_caller_set(const CrustaceanOwnCaller*, CrustaceanKey key, CrustaceanKey value);
CrustaceanOwnVerdict crustacean_own_caller_change(const CrustaceanOwnCaller*,
                                                  uint32_t operation,
                                                  CrustaceanKey key,
                                                  CrustaceanKey operand,
                                                  CrustaceanAtomic*);
void crustacean_conflicts_listed(CrustaceanItems<CrustaceanSpan>, CrustaceanSpan, CrustaceanCollector<CrustaceanReadRow>);
CrustaceanOutcome crustacean_stamped_key_foreseen(CrustaceanKey key,
                                                  int64_t floor,
                                                  CrustaceanKey end,
                                                  CrustaceanCollector<CrustaceanForeseen>);
CrustaceanOutcome crustacean_stamped_key_settled(CrustaceanKey key,
                                                 CrustaceanKey stamp,
                                                 CrustaceanCollector<CrustaceanKey>);
void crustacean_own_options_replayed(CrustaceanItems<int32_t>, CrustaceanCollector<size_t>);
uint64_t crustacean_debriefed_run(CrustaceanDebriefedDesk*, CrustaceanCompletion);
void crustacean_debriefed_line(const CrustaceanSpokenStatement*, CrustaceanCollector<CrustaceanKey>);
void crustacean_long_run_warning(const CrustaceanSpokenRun*, CrustaceanCollector<CrustaceanKey>);

void crustacean_debriefed_drop(CrustaceanDebriefedDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_debriefed_attempt(CrustaceanDebriefedDesk* desk) {
	const Optional<Future<Void>> attempt = desk->attempt();
	return attempt.present() ? toOperation(attempt.get()) : nullptr;
}
void crustacean_debriefed_publish(CrustaceanDebriefedDesk* desk,
                                  CrustaceanEnding ending,
                                  CrustaceanKey label,
                                  CrustaceanOutcome fault) {
	desk->publish(ending, toRef(label).toString(), toError(fault));
}
}

CrustaceanOwnVerdict crustaceanJudgedRead(const CrustaceanOwnCaller& caller) {
	return crustacean_own_caller_reads(&caller);
}

CrustaceanOwnVerdict crustaceanJudgedNote(const CrustaceanOwnCaller& caller) {
	return crustacean_own_caller_notes(&caller);
}

CrustaceanOwnVerdict crustaceanJudged(const CrustaceanOwnCaller& caller, CrustaceanKeyErrand errand, KeyRef key) {
	return crustacean_own_caller_key(&caller, errand, toCrustacean(key));
}

CrustaceanOwnVerdict crustaceanJudged(const CrustaceanOwnCaller& caller,
                                      CrustaceanRangeErrand errand,
                                      const KeyRangeRef& keys) {
	return crustacean_own_caller_range(&caller, errand, toCrustacean(keys));
}

CrustaceanOwnVerdict crustaceanJudged(const CrustaceanOwnCaller& caller, const CrustaceanReadQuery& query) {
	return crustacean_own_caller_scan(&caller, &query);
}

CrustaceanOwnVerdict crustaceanJudged(const CrustaceanOwnCaller& caller,
                                      const CrustaceanReadQuery& query,
                                      CrustaceanOwnIsolation isolation) {
	return crustacean_own_caller_scan_mapped(&caller, &query, isolation);
}

CrustaceanOwnVerdict crustaceanJudgedSet(const CrustaceanOwnCaller& caller, KeyRef key, ValueRef value) {
	return crustacean_own_caller_set(&caller, toCrustacean(key), toCrustacean(value));
}

CrustaceanOwnVerdict crustaceanJudgedChange(const CrustaceanOwnCaller& caller,
                                            uint32_t operation,
                                            KeyRef key,
                                            ValueRef operand,
                                            CrustaceanAtomic& atomic) {
	return crustacean_own_caller_change(&caller, operation, toCrustacean(key), toCrustacean(operand), &atomic);
}

std::vector<KeyValue> crustaceanListedConflicts(const std::vector<KeyRange>& ranges, KeyRangeRef within) {
	std::vector<CrustaceanSpan> spans;
	spans.reserve(ranges.size());
	for (const auto& range : ranges) {
		spans.push_back(toCrustacean(range));
	}
	std::vector<KeyValue> rows;
	crustacean_conflicts_listed(
	    { spans.data(), spans.size() }, toCrustacean(within), { &rows, [](void* rows, CrustaceanReadRow row) {
		                                                       static_cast<std::vector<KeyValue>*>(rows)->push_back(
		                                                           KeyValueRef(toRef(row.key), toRef(row.value)));
	                                                       } });
	return rows;
}

CrustaceanForeseenKey crustaceanForeseenKey(KeyRef stamped, Version floor, KeyRef end) {
	CrustaceanForeseenKey foreseen;
	demand(crustacean_stamped_key_foreseen(
	    toCrustacean(stamped), floor, toCrustacean(end), { &foreseen, [](void* foreseen, CrustaceanForeseen found) {
		                                                      *static_cast<CrustaceanForeseenKey*>(foreseen) = {
			                                                      toRange(found.possible), toRef(found.lowest)
		                                                      };
	                                                      } }));
	return foreseen;
}

static void keepKey(void* kept, CrustaceanKey key) {
	*static_cast<Key*>(kept) = toRef(key);
}

static void keepText(void* kept, CrustaceanKey text) {
	*static_cast<Optional<std::string>*>(kept) = toRef(text).toString();
}

Key crustaceanStampedKey(KeyRef stamped, StringRef stamp) {
	Key key;
	demand(crustacean_stamped_key_settled(toCrustacean(stamped), toCrustacean(stamp), { &key, keepKey }));
	return key;
}

std::vector<size_t> crustaceanReplayedOptions(const std::vector<int32_t>& options) {
	std::vector<size_t> places;
	crustacean_own_options_replayed({ options.data(), options.size() }, { &places, [](void* places, size_t place) {
		                                                                     static_cast<std::vector<size_t>*>(places)
		                                                                         ->push_back(place);
	                                                                     } });
	return places;
}

Future<Void> crustaceanDebrief(CrustaceanDebriefedDesk* desk) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_debriefed_run(desk, completion); });
}

static CrustaceanKey spoken(const std::string& text) {
	return { reinterpret_cast<const uint8_t*>(text.data()), text.size() };
}

static CrustaceanKey spoken(const Optional<std::string>& text) {
	return text.present() ? spoken(text.get()) : CrustaceanKey{ nullptr, 0 };
}

std::string CrustaceanDebriefStatement::line(const std::string& message) const {
	const CrustaceanSpokenStatement statement{
		spoken(label), spoken(error), spoken(message), readVersion, commitVersion, ending
	};
	Optional<std::string> line;
	crustacean_debriefed_line(&statement, { &line, keepText });
	return line.get();
}

Optional<std::string> CrustaceanLongRun::warning() const {
	const CrustaceanSpokenRun run{ silence, elapsed, retries, spoken(name), spoken(failure) };
	Optional<std::string> warning;
	crustacean_long_run_warning(&run, { &warning, keepText });
	return warning;
}
