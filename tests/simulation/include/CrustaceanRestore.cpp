#include "CrustaceanRestore.h"
#include "fdbrpc/Stats.h"
#include "flow/SystemMonitor.h"

struct CrustaceanCounterNames {
	std::string role;
	std::vector<std::string> counters;
};

static const CrustaceanCounterNames counterNames[] = {
	{ "Loader",
	  { "LoadedRangeBytes",
	    "LoadedLogBytes",
	    "SentBytes",
	    "SampledRangeBytes",
	    "SampledLogBytes",
	    "OldLogMutations" } },
	{ "Applier",
	  { "ReceivedBytes",
	    "ReceivedWeightedMutations",
	    "ReceivedMutations",
	    "ReceivedAtomicOps",
	    "AppliedBytes",
	    "AppliedWeightedBytes",
	    "AppliedMutations",
	    "AppliedAtomicOps",
	    "AppliedTxns",
	    "AppliedTxnRetries",
	    "FetchKeys",
	    "FetchTxns",
	    "FetchTxnRetries",
	    "ClearOps",
	    "ClearTxns" } },
};

class CrustaceanCounters : NonCopyable {
public:
	CrustaceanCounters(const CrustaceanCounterNames& names, UID id, int batch)
	  : collection(names.role + "Batch", id.toString() + ":" + std::to_string(batch)) {
		for (const std::string& name : names.counters) {
			counters.push_back(std::make_unique<Counter>(name, collection));
		}
		std::string metrics = "Restore" + names.role + "Metrics";
		logger = collection.traceCounters("Fast" + metrics + std::to_string(batch),
		                                  id,
		                                  SERVER_KNOBS->FASTRESTORE_ROLE_LOGGING_DELAY,
		                                  id.toString() + "/" + metrics + "/" + std::to_string(batch));
	}

	void add(size_t counter, int64_t amount) { *counters[counter] += amount; }

private:
	CounterCollection collection;
	std::vector<std::unique_ptr<Counter>> counters;
	Future<Void> logger;
};

struct CrustaceanBackupUsage {
	double cpuPercent, memory, residentMemory;
};

extern "C" {
CrustaceanCounters* crustacean_restore_counters_new(int32_t role, CrustaceanBackupUid id, int32_t batch) {
	return new CrustaceanCounters(counterNames[role], UID(id.part[0], id.part[1]), batch);
}
void crustacean_restore_counters_add(CrustaceanCounters* counters, size_t counter, int64_t amount) {
	counters->add(counter, amount);
}
void crustacean_restore_counters_drop(CrustaceanCounters* counters) {
	delete counters;
}
int32_t crustacean_process_usage(CrustaceanBackupUsage* usage) {
	SystemStatistics statistics = getSystemStatistics();
	if (statistics.initialized) {
		*usage = { 100 * statistics.processCPUSeconds / statistics.elapsed,
			       double(statistics.processMemory),
			       double(statistics.processResidentMemory) };
	}
	return statistics.initialized;
}
int64_t crustacean_process_memory() {
	return getSystemStatistics().processMemory;
}
size_t crustacean_errands_count(const CrustaceanErrands* batch) {
	return batch->count();
}
CrustaceanBackupUid crustacean_errands_recipient(const CrustaceanErrands* batch, size_t index) {
	return toCrustacean(batch->recipient(index));
}
Standalone<StringRef>* crustacean_errands_describe(const CrustaceanErrands* batch, size_t index) {
	return new Standalone<StringRef>(StringRef(batch->describe(index)));
}
CrustaceanOperation* crustacean_errands_send(CrustaceanErrands* batch, size_t index) {
	return batch->send(index);
}
void crustacean_errands_renew(CrustaceanErrands* batch) {
	batch->renew();
}
void crustacean_errands_drop(CrustaceanErrands* batch) {
	delete batch;
}
CrustaceanRequestKnobs crustacean_restore_request_knobs() {
	return {};
}
const char* crustacean_restore_explain(int32_t code) {
	return Error::fromCode(code).what();
}
}
