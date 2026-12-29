#pragma once

struct CrustaceanRedwoodTally {
	RedwoodMetrics::metrics operations;
	RedwoodMetrics::Level::Counters levels[RedwoodMetrics::btreeLevels + 1];
	int64_t cacheCount, cacheMoved, cacheSize, decodedSize;
};
static_assert(sizeof(CrustaceanRedwoodTally) == 1104);

struct CrustaceanRedwoodEntry {
	CrustaceanKey name;
	int64_t value;
};
struct CrustaceanRedwoodRhythm {
	double reportInterval, histogramInterval;
};

extern "C" {
uint64_t crustacean_redwood_journal_keep(CrustaceanRedwoodRhythm, CrustaceanCompletion);

void crustacean_redwood_journal_clear() {
	g_redwoodMetrics.clear();
}
void crustacean_redwood_journal_write_histograms(double elapsed) {
	g_redwoodMetrics.logHistograms(elapsed);
}
void crustacean_redwood_journal_tally(CrustaceanRedwoodTally* tally) {
	const CrustaceanPagerEvictor* evictor = CrustaceanPagerEvictor::getEvictor();
	tally->operations = g_redwoodMetrics.metric;
	for (size_t height = 0; height <= RedwoodMetrics::btreeLevels; ++height) {
		tally->levels[height] = g_redwoodMetrics.levels[height].metrics;
	}
	tally->cacheCount = evictor->getCountUsed();
	tally->cacheMoved = evictor->getCountMoved();
	tally->cacheSize = evictor->getSizeUsed();
	tally->decodedSize = evictor->reservedSize;
}
const CrustaceanPagerLock* crustacean_redwood_journal_turns() {
	return g_redwoodMetrics.ioLock == nullptr ? nullptr : g_redwoodMetrics.ioLock->handle();
}
void crustacean_redwood_journal_write(CrustaceanItems<CrustaceanRedwoodEntry> entries) {
	TraceEvent event("RedwoodMetrics");
	event.detail("Elapsed", now() - g_redwoodMetrics.startTime);
	for (const auto& entry : std::span(entries.first, entries.count)) {
		event.detail(toRef(entry.name).toString(), entry.value);
	}
}
}

Future<Void> redwoodMetricsLogger() {
	const CrustaceanRedwoodRhythm rhythm{ SERVER_KNOBS->REDWOOD_METRICS_INTERVAL,
		                                  SERVER_KNOBS->REDWOOD_HISTOGRAM_INTERVAL };
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_redwood_journal_keep(rhythm, completion); });
}
