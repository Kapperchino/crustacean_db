#include "CrustaceanProfiling.h"

struct CrustaceanProfileReport {
	CrustaceanKey name, body;
};

struct CrustaceanSlicing {
	uint64_t bytes;
	CrustaceanKey id;
};

extern "C" {
uint64_t crustacean_client_profiling_run(CrustaceanClientProfilingDesk*, CrustaceanKey prefix, uint64_t leastCapacity, int64_t mostRead, CrustaceanCompletion);

void crustacean_client_profiling_drop(CrustaceanClientProfilingDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_client_profiling_refresh(CrustaceanClientProfilingDesk* desk) {
	return toOperation(desk->refresh());
}
double crustacean_client_profiling_rest(CrustaceanClientProfilingDesk* desk) {
	return desk->rest();
}
void crustacean_client_profiling_reports(CrustaceanClientProfilingDesk* desk, CrustaceanCollector<CrustaceanProfileReport> reports) {
	for (auto& report : desk->reports()) {
		reports({ toCrustacean(StringRef(report.first)), { static_cast<const uint8_t*>(report.second.getData()), size_t(report.second.getLength()) } });
	}
}
void crustacean_client_profiling_slicing(CrustaceanClientProfilingDesk* desk, CrustaceanCollector<CrustaceanSlicing> slicings) {
	const auto slicing = desk->slicing();
	slicings({ uint64_t(slicing.first), toCrustacean(StringRef(slicing.second)) });
}
uint64_t crustacean_client_profiling_capacity(CrustaceanClientProfilingDesk* desk) {
	return desk->capacity();
}
void crustacean_client_profiling_forget_reports(CrustaceanClientProfilingDesk* desk) {
	desk->forgetReports();
}
CrustaceanOperation* crustacean_client_profiling_configured(CrustaceanClientProfilingDesk* desk) {
	return toOperation(desk->configured());
}
int32_t crustacean_client_profiling_lot(CrustaceanClientProfilingDesk* desk) {
	return desk->lot();
}
int64_t crustacean_client_profiling_most_kept(CrustaceanClientProfilingDesk* desk) {
	return desk->mostKept();
}
void crustacean_client_profiling_begin(CrustaceanClientProfilingDesk* desk) {
	desk->begin();
}
void crustacean_client_profiling_put(CrustaceanClientProfilingDesk* desk, CrustaceanKey key, CrustaceanKey value) {
	desk->put(toRef(key), toRef(value));
}
void crustacean_client_profiling_count(CrustaceanClientProfilingDesk* desk, int64_t bytes) {
	desk->count(bytes);
}
CrustaceanOperation* crustacean_client_profiling_commit(CrustaceanClientProfilingDesk* desk) {
	return toOperation(desk->commit());
}
CrustaceanOperation* crustacean_client_profiling_recover(CrustaceanClientProfilingDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}
void crustacean_client_profiling_lament(CrustaceanClientProfilingDesk* desk, CrustaceanOutcome fault, size_t bytes) {
	desk->lament(toError(fault), bytes);
}
void crustacean_client_profiling_give_up(CrustaceanClientProfilingDesk* desk, CrustaceanOutcome fault) {
	desk->giveUp(toError(fault));
}
void crustacean_client_profiling_announce_trim(CrustaceanClientProfilingDesk* desk) {
	desk->announceTrim();
}
CrustaceanOperation* crustacean_client_profiling_read_total(CrustaceanClientProfilingDesk* desk) {
	return toOperation(desk->readTotal());
}
void crustacean_client_profiling_total(CrustaceanClientProfilingDesk* desk, CrustaceanCollector<int64_t> totals) {
	const Optional<int64_t> total = desk->total();
	if (total.present()) {
		totals(total.get());
	}
}
CrustaceanOperation* crustacean_client_profiling_read_oldest(CrustaceanClientProfilingDesk* desk, int64_t bytes) {
	return toOperation(desk->readOldest(bytes));
}
void crustacean_client_profiling_oldest(CrustaceanClientProfilingDesk* desk, CrustaceanCollector<int64_t> sizes) {
	for (const auto& row : desk->oldest()) {
		sizes(row.key.size() + row.value.size());
	}
}
void crustacean_client_profiling_clear_oldest(CrustaceanClientProfilingDesk* desk, size_t rows, int64_t bytes) {
	desk->clearOldest(rows, bytes);
}
}

Future<Void> crustaceanUploadProfiles(CrustaceanClientProfilingDesk* desk, KeyRef prefix, int64_t leastCapacity, int64_t mostRead) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_client_profiling_run(desk, toCrustacean(prefix), leastCapacity, mostRead, completion);
	});
}
