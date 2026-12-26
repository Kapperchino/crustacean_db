#include "CrustaceanBlobRanges.h"

struct CrustaceanPerhapsVersion {
	int32_t isPresent;
	int64_t version;
};

static CrustaceanPerhapsVersion perhaps(const Optional<Version>& version) {
	return { version.present(), version.orDefault(0) };
}

extern "C" {
uint64_t crustacean_blob_ranges_listing_run(CrustaceanBlobListingDesk*, size_t limit, CrustaceanCompletion);
uint64_t crustacean_blob_ranges_purge_run(CrustaceanBlobPurgeDesk*, int64_t wanted, CrustaceanCompletion);
uint64_t crustacean_blob_ranges_outlasting_run(CrustaceanBlobOutlastingDesk*, CrustaceanCompletion);
uint64_t crustacean_blob_ranges_verifying_run(CrustaceanBlobVerifyingDesk*, CrustaceanPerhapsVersion wanted, size_t batch, CrustaceanCompletion);
uint64_t crustacean_blob_ranges_checking_run(CrustaceanBlobCheckingDesk*, CrustaceanPerhapsVersion wanted, CrustaceanCompletion);
uint64_t crustacean_blob_ranges_census_run(CrustaceanBlobCensusDesk*, CrustaceanCompletion);
uint64_t crustacean_blob_ranges_restoring_run(CrustaceanBlobRestoringDesk*, CrustaceanCompletion);
uint64_t crustacean_blob_ranges_marking_run(CrustaceanBlobMarkingDesk*, int32_t isActive, CrustaceanCompletion);
uint64_t crustacean_blob_ranges_flushing_run(CrustaceanBlobFlushingDesk*, CrustaceanCompletion);

void crustacean_blob_ranges_listing_drop(CrustaceanBlobListingDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_blob_ranges_listing_read(CrustaceanBlobListingDesk* desk) {
	return toOperation(desk->read());
}
void crustacean_blob_ranges_listing_activities(CrustaceanBlobListingDesk* desk, CrustaceanCollector<int32_t> activities) {
	for (const int32_t activity : desk->activities()) {
		activities(activity);
	}
}
void crustacean_blob_ranges_listing_keep(CrustaceanBlobListingDesk* desk, size_t row) {
	desk->keep(row);
}
int32_t crustacean_blob_ranges_listing_remainder(CrustaceanBlobListingDesk* desk) {
	return desk->remainder();
}

void crustacean_blob_ranges_purge_drop(CrustaceanBlobPurgeDesk* desk) {
	delete desk;
}
void crustacean_blob_ranges_purge_prefer(CrustaceanBlobPurgeDesk* desk) {
	desk->prefer();
}
CrustaceanOperation* crustacean_blob_ranges_purge_read_version(CrustaceanBlobPurgeDesk* desk) {
	return toOperation(desk->readVersion());
}
void crustacean_blob_ranges_purge_reset(CrustaceanBlobPurgeDesk* desk) {
	desk->reset();
}
void crustacean_blob_ranges_purge_reject_version(CrustaceanBlobPurgeDesk* desk, int64_t version) {
	desk->rejectVersion(version);
}
CrustaceanOperation* crustacean_blob_ranges_purge_tenant_ready(CrustaceanBlobPurgeDesk* desk) {
	const Optional<Future<Void>> work = desk->tenantReady();
	return work.present() ? toOperation(work.get()) : nullptr;
}
void crustacean_blob_ranges_purge_enter_tenant(CrustaceanBlobPurgeDesk* desk) {
	desk->enterTenant();
}
CrustaceanOperation* crustacean_blob_ranges_purge_find_edges(CrustaceanBlobPurgeDesk* desk) {
	return toOperation(desk->findEdges());
}
int32_t crustacean_blob_ranges_purge_alignment(CrustaceanBlobPurgeDesk* desk) {
	return desk->alignment();
}
void crustacean_blob_ranges_purge_reject_range(CrustaceanBlobPurgeDesk* desk, int64_t version) {
	desk->rejectRange(version);
}
void crustacean_blob_ranges_purge_write(CrustaceanBlobPurgeDesk* desk, int64_t version) {
	desk->write(version);
}
CrustaceanOperation* crustacean_blob_ranges_purge_commit(CrustaceanBlobPurgeDesk* desk) {
	return toOperation(desk->commit());
}
CrustaceanOperation* crustacean_blob_ranges_purge_learn_key(CrustaceanBlobPurgeDesk* desk) {
	return toOperation(desk->learnKey());
}
CrustaceanOperation* crustacean_blob_ranges_purge_recover(CrustaceanBlobPurgeDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}

void crustacean_blob_ranges_outlasting_drop(CrustaceanBlobOutlastingDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_blob_ranges_outlasting_read(CrustaceanBlobOutlastingDesk* desk) {
	return toOperation(desk->read());
}
int32_t crustacean_blob_ranges_outlasting_presence(CrustaceanBlobOutlastingDesk* desk) {
	return desk->presence();
}
void crustacean_blob_ranges_outlasting_watch(CrustaceanBlobOutlastingDesk* desk) {
	desk->watch();
}
CrustaceanOperation* crustacean_blob_ranges_outlasting_commit(CrustaceanBlobOutlastingDesk* desk) {
	return toOperation(desk->commit());
}
CrustaceanOperation* crustacean_blob_ranges_outlasting_changed(CrustaceanBlobOutlastingDesk* desk) {
	return toOperation(desk->changed());
}
void crustacean_blob_ranges_outlasting_reset(CrustaceanBlobOutlastingDesk* desk) {
	desk->reset();
}
CrustaceanOperation* crustacean_blob_ranges_outlasting_recover(CrustaceanBlobOutlastingDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}

void crustacean_blob_ranges_verifying_drop(CrustaceanBlobVerifyingDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_blob_ranges_verifying_read_version(CrustaceanBlobVerifyingDesk* desk) {
	return toOperation(desk->readVersion());
}
void crustacean_blob_ranges_verifying_reject_version(CrustaceanBlobVerifyingDesk* desk, int64_t version) {
	desk->rejectVersion(version);
}
CrustaceanOperation* crustacean_blob_ranges_verifying_tenant_ready(CrustaceanBlobVerifyingDesk* desk) {
	const Optional<Future<Void>> work = desk->tenantReady();
	return work.present() ? toOperation(work.get()) : nullptr;
}
void crustacean_blob_ranges_verifying_enter_tenant(CrustaceanBlobVerifyingDesk* desk) {
	desk->enterTenant();
}
void crustacean_blob_ranges_verifying_range(CrustaceanBlobVerifyingDesk* desk, CrustaceanCollector<CrustaceanSpan> spans) {
	const KeyRange span = desk->range();
	spans({ toCrustacean(span.begin), toCrustacean(span.end) });
}
CrustaceanOperation* crustacean_blob_ranges_verifying_load(CrustaceanBlobVerifyingDesk* desk, CrustaceanKey begin) {
	return toOperation(desk->load(toRef(begin)));
}
void crustacean_blob_ranges_verifying_granules(CrustaceanBlobVerifyingDesk* desk, CrustaceanCollector<CrustaceanSpan> spans) {
	for (const KeyRange& span : desk->granules()) {
		spans({ toCrustacean(span.begin), toCrustacean(span.end) });
	}
}
void crustacean_blob_ranges_verifying_check(CrustaceanBlobVerifyingDesk* desk, CrustaceanSpan span, CrustaceanPerhapsVersion version) {
	desk->check(KeyRangeRef(toRef(span.begin), toRef(span.end)), version.isPresent ? Optional<Version>(version.version) : Optional<Version>());
}
CrustaceanOperation* crustacean_blob_ranges_verifying_checked(CrustaceanBlobVerifyingDesk* desk) {
	return toOperation(desk->checked());
}
CrustaceanOperation* crustacean_blob_ranges_verifying_recover(CrustaceanBlobVerifyingDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}
void crustacean_blob_ranges_verifying_settle(CrustaceanBlobVerifyingDesk* desk, int64_t version) {
	desk->settle(version);
}

void crustacean_blob_ranges_checking_drop(CrustaceanBlobCheckingDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_blob_ranges_checking_read_version(CrustaceanBlobCheckingDesk* desk) {
	return toOperation(desk->readVersion());
}
CrustaceanOperation* crustacean_blob_ranges_checking_summarize(CrustaceanBlobCheckingDesk* desk, int64_t version) {
	return toOperation(desk->summarize(version));
}
CrustaceanOperation* crustacean_blob_ranges_checking_recover(CrustaceanBlobCheckingDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}
void crustacean_blob_ranges_checking_settle(CrustaceanBlobCheckingDesk* desk, int64_t version) {
	desk->settle(version);
}

void crustacean_blob_ranges_census_drop(CrustaceanBlobCensusDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_blob_ranges_census_tenant_ready(CrustaceanBlobCensusDesk* desk) {
	const Optional<Future<Void>> work = desk->tenantReady();
	return work.present() ? toOperation(work.get()) : nullptr;
}
void crustacean_blob_ranges_census_enter_tenant(CrustaceanBlobCensusDesk* desk) {
	desk->enterTenant();
}
CrustaceanOperation* crustacean_blob_ranges_census_read(CrustaceanBlobCensusDesk* desk) {
	return toOperation(desk->read());
}
CrustaceanOperation* crustacean_blob_ranges_census_recover(CrustaceanBlobCensusDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}
void crustacean_blob_ranges_census_publish(CrustaceanBlobCensusDesk* desk) {
	desk->publish();
}

void crustacean_blob_ranges_restoring_drop(CrustaceanBlobRestoringDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_blob_ranges_restoring_read(CrustaceanBlobRestoringDesk* desk) {
	return toOperation(desk->read());
}
CrustaceanOutcome crustacean_blob_ranges_restoring_progress(CrustaceanBlobRestoringDesk* desk) {
	return attempted([&] { return desk->progress(); });
}
void crustacean_blob_ranges_restoring_write(CrustaceanBlobRestoringDesk* desk) {
	desk->write();
}
CrustaceanOperation* crustacean_blob_ranges_restoring_commit(CrustaceanBlobRestoringDesk* desk) {
	return toOperation(desk->commit());
}
CrustaceanOperation* crustacean_blob_ranges_restoring_recover(CrustaceanBlobRestoringDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}
void crustacean_blob_ranges_restoring_settle(CrustaceanBlobRestoringDesk* desk, int32_t isDone) {
	desk->settle(isDone);
}

void crustacean_blob_ranges_marking_drop(CrustaceanBlobMarkingDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_blob_ranges_marking_tenant_ready(CrustaceanBlobMarkingDesk* desk) {
	const Optional<Future<Void>> work = desk->tenantReady();
	return work.present() ? toOperation(work.get()) : nullptr;
}
void crustacean_blob_ranges_marking_enter_tenant(CrustaceanBlobMarkingDesk* desk) {
	desk->enterTenant();
}
void crustacean_blob_ranges_marking_range(CrustaceanBlobMarkingDesk* desk, CrustaceanCollector<CrustaceanSpan> spans) {
	const KeyRange span = desk->range();
	spans({ toCrustacean(span.begin), toCrustacean(span.end) });
}
CrustaceanOperation* crustacean_blob_ranges_marking_find_begin(CrustaceanBlobMarkingDesk* desk) {
	return toOperation(desk->findBegin());
}
CrustaceanOperation* crustacean_blob_ranges_marking_find_end(CrustaceanBlobMarkingDesk* desk) {
	return toOperation(desk->findEnd());
}
void crustacean_blob_ranges_marking_found(CrustaceanBlobMarkingDesk* desk, CrustaceanCollector<CrustaceanSpan> spans) {
	const Optional<KeyRange> span = desk->found();
	if (span.present()) {
		spans({ toCrustacean(span.get().begin), toCrustacean(span.get().end) });
	}
}
CrustaceanOperation* crustacean_blob_ranges_marking_write(CrustaceanBlobMarkingDesk* desk) {
	return toOperation(desk->write());
}
void crustacean_blob_ranges_marking_write_log(CrustaceanBlobMarkingDesk* desk) {
	desk->writeLog();
}
CrustaceanOperation* crustacean_blob_ranges_marking_commit(CrustaceanBlobMarkingDesk* desk) {
	return toOperation(desk->commit());
}
CrustaceanOperation* crustacean_blob_ranges_marking_recover(CrustaceanBlobMarkingDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}
void crustacean_blob_ranges_marking_settle(CrustaceanBlobMarkingDesk* desk, int32_t isDone) {
	desk->settle(isDone);
}

void crustacean_blob_ranges_flushing_drop(CrustaceanBlobFlushingDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_blob_ranges_flushing_tenant_ready(CrustaceanBlobFlushingDesk* desk) {
	const Optional<Future<Void>> work = desk->tenantReady();
	return work.present() ? toOperation(work.get()) : nullptr;
}
void crustacean_blob_ranges_flushing_enter_tenant(CrustaceanBlobFlushingDesk* desk) {
	desk->enterTenant();
}
CrustaceanOperation* crustacean_blob_ranges_flushing_read_version(CrustaceanBlobFlushingDesk* desk) {
	const Optional<Future<Void>> work = desk->readVersion();
	return work.present() ? toOperation(work.get()) : nullptr;
}
CrustaceanOperation* crustacean_blob_ranges_flushing_flush(CrustaceanBlobFlushingDesk* desk) {
	return toOperation(desk->flush());
}
void crustacean_blob_ranges_flushing_settle(CrustaceanBlobFlushingDesk* desk, int32_t isDone) {
	desk->settle(isDone);
}
}

Future<Void> crustaceanListBlobRanges(CrustaceanBlobListingDesk* desk, size_t limit) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_blob_ranges_listing_run(desk, limit, completion);
	});
}

Future<Void> crustaceanPurgeBlobs(CrustaceanBlobPurgeDesk* desk, Version wanted) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_blob_ranges_purge_run(desk, wanted, completion);
	});
}

Future<Void> crustaceanOutlastPurge(CrustaceanBlobOutlastingDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_blob_ranges_outlasting_run(desk, completion);
	});
}

Future<Void> crustaceanVerifyBlobs(CrustaceanBlobVerifyingDesk* desk, const Optional<Version>& wanted, size_t batch) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_blob_ranges_verifying_run(desk, perhaps(wanted), batch, completion);
	});
}

Future<Void> crustaceanCheckBlobs(CrustaceanBlobCheckingDesk* desk, const Optional<Version>& wanted) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_blob_ranges_checking_run(desk, perhaps(wanted), completion);
	});
}

Future<Void> crustaceanTakeBlobCensus(CrustaceanBlobCensusDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_blob_ranges_census_run(desk, completion);
	});
}

Future<Void> crustaceanRestoreBlobs(CrustaceanBlobRestoringDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_blob_ranges_restoring_run(desk, completion);
	});
}

Future<Void> crustaceanMarkBlobs(CrustaceanBlobMarkingDesk* desk, bool isActive) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_blob_ranges_marking_run(desk, isActive, completion);
	});
}

Future<Void> crustaceanFlushBlobs(CrustaceanBlobFlushingDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_blob_ranges_flushing_run(desk, completion);
	});
}
