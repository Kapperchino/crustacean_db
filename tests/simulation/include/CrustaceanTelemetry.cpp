#include "CrustaceanBytes.h"
#include "CrustaceanDatabase.h"
#include "CrustaceanFlow.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/ReadYourWrites.h"
#include "fdbserver/MetricLogger.actor.h"
#include "flow/IConnection.h"
#include "flow/IUDPSocket.h"
#include "flow/OTELMetrics.h"
#include "flow/TDMetric.actor.h"
#include <sys/socket.h>

struct CrustaceanMeters {
	Future<Database> database;
	TDMetricCollection* collection = nullptr;
};
struct CrustaceanListedMetric {
	Reference<BaseMetric> metric;
};
struct CrustaceanMeterIdentity {
	CrustaceanKey name;
	CrustaceanKey kind;
	CrustaceanKey id;
};
enum class CrustaceanMeterSignal : int32_t { Added, Enabled, Reregistered };
enum class CrustaceanMeterStage : int32_t { Unused, Idle, Recording };
enum class CrustaceanMeterManner : int32_t { Set, Append };
struct CrustaceanMeterEntry {
	CrustaceanKey key;
	CrustaceanKey value;
	CrustaceanMeterManner manner;
};

namespace {

class MeterReader final : public IMetricDB {
public:
	Reference<ReadYourWritesTransaction> transaction;

	Future<Optional<Standalone<StringRef>>> getLastBlock(Standalone<StringRef> key) override {
		return map(transaction->getRange(normalKeys.withPrefix(key), 1, Snapshot::True, Reverse::True),
		           [](const RangeResult& rows) {
			           return rows.size() == 1 ? Optional<Standalone<StringRef>>(Value(rows[0].value, rows.arena()))
			                                   : Optional<Standalone<StringRef>>();
		           });
	}
};

MetricKeyRef meterKey(const CrustaceanListedMetric* meter, CrustaceanKey space, CrustaceanKey address) {
	MetricKeyRef key;
	key.prefix = toRef(space);
	key.address = toRef(address);
	key.name = meter->metric->metricName;
	return key;
}

} // namespace

struct CrustaceanMeterPage {
	MetricBatch batch;
	MeterReader reader;
};

enum class CrustaceanMetricModel : int32_t { Statsd, Otlp };
enum class CrustaceanMetricLedger : int32_t { Gauges, Sums, Histograms, Messages };

struct CrustaceanMetricLine {
	CrustaceanMetricModel model;
	Future<Reference<IUDPSocket>> socket;
	Future<Void> receiver;
};
struct CrustaceanMetricAttribute {
	CrustaceanKey key;
	CrustaceanKey value;
};
struct CrustaceanMetricPoint {
	double started;
	double recorded;
	CrustaceanItems<CrustaceanMetricAttribute> attributes;
	const int64_t* integer;
	double real;
	uint8_t flags;
};
struct CrustaceanMetricSeries {
	CrustaceanKey name;
	CrustaceanItems<CrustaceanMetricPoint> points;
	uint8_t aggregation;
	uint8_t isMonotonic;
};
struct CrustaceanMetricDistribution {
	double errorGuarantee;
	CrustaceanItems<CrustaceanMetricAttribute> attributes;
	double started;
	double recorded;
	uint64_t count;
	double sum;
	double least;
	double most;
	CrustaceanItems<uint32_t> buckets;
	uint8_t flags;
};
struct CrustaceanMetricHistogram {
	CrustaceanKey name;
	CrustaceanItems<CrustaceanMetricDistribution> points;
	uint8_t aggregation;
};

Future<Void> startMetricsSimulationServer(MetricsDataModel const& model);

namespace {

CrustaceanKey metricText(const std::string& text) {
	return toCrustacean(StringRef(reinterpret_cast<const uint8_t*>(text.data()), text.size()));
}

template <class T>
CrustaceanItems<T> metricItems(const std::vector<T>& items) {
	return { items.data(), items.size() };
}

template <class Point>
std::vector<std::vector<CrustaceanMetricAttribute>> metricAttributes(const std::vector<Point>& points) {
	std::vector<std::vector<CrustaceanMetricAttribute>> attributes;
	for (const Point& point : points) {
		attributes.emplace_back();
		for (const OTEL::Attribute& attribute : point.attributes) {
			attributes.back().push_back({ metricText(attribute.key), metricText(attribute.value) });
		}
	}
	return attributes;
}

void visitSeries(const std::string& name,
                 const std::vector<OTEL::NumberDataPoint>& points,
                 OTEL::AggregationTemporality aggregation,
                 bool isMonotonic,
                 CrustaceanCollector<CrustaceanMetricSeries> visit) {
	const auto attributes = metricAttributes(points);
	std::vector<CrustaceanMetricPoint> raw;
	for (const OTEL::NumberDataPoint& point : points) {
		const double* real = std::get_if<double>(&point.val);
		raw.push_back({ point.startTime,
		                point.recordTime,
		                metricItems(attributes[raw.size()]),
		                std::get_if<int64_t>(&point.val),
		                real ? *real : 0.0,
		                uint8_t(point.flags) });
	}
	visit({ metricText(name), metricItems(raw), uint8_t(aggregation), uint8_t(isMonotonic) });
}

} // namespace

extern "C" {
uint64_t crustacean_meters_keep(CrustaceanMeters*, CrustaceanKey space, CrustaceanCompletion);
uint64_t crustacean_metrics_emit(CrustaceanMetricLine*, CrustaceanCompletion);

void crustacean_telemetry_close(CrustaceanMeters* meters) {
	delete meters;
}
void crustacean_meters_address(CrustaceanMeters* meters, CrustaceanCollector<CrustaceanKey> visit) {
	meters->collection = TDMetricCollection::getTDMetrics();
	if (meters->collection && meters->collection->init()) {
		visit(toCrustacean(meters->collection->address));
	}
}
CrustaceanOperation* crustacean_meters_opened(CrustaceanMeters* meters) {
	return toOperation(success(meters->database));
}
CrustaceanBackupTransaction* crustacean_meters_begin(CrustaceanMeters* meters, int32_t readsItsWrites) {
	return crustacean_transaction_begin(meters->database.get().getPtr(), readsItsWrites);
}
void crustacean_meters_list(CrustaceanMeters* meters, CrustaceanCollector<CrustaceanListedMetric*> visit) {
	for (auto& it : meters->collection->metricMap) {
		visit(new CrustaceanListedMetric{ it.value });
	}
}
CrustaceanOperation* crustacean_meters_signal(CrustaceanMeters* meters, CrustaceanMeterSignal signal) {
	switch (signal) {
	case CrustaceanMeterSignal::Added:
		return toOperation(meters->collection->metricAdded.onTrigger());
	case CrustaceanMeterSignal::Enabled:
		return toOperation(meters->collection->metricEnabled.onTrigger());
	case CrustaceanMeterSignal::Reregistered:
		return toOperation(meters->collection->metricRegistrationChanged.onTrigger());
	}
	UNREACHABLE();
}
size_t crustacean_meters_rolls(CrustaceanMeters* meters) {
	return meters->collection->rollTimes.size();
}
void crustacean_meters_next_roll(CrustaceanMeters* meters, CrustaceanCollector<uint64_t> visit) {
	if (meters->collection->rollTimes.size()) {
		visit(meters->collection->rollTimes.front());
		meters->collection->rollTimes.pop_front();
	}
}
void crustacean_meters_catch_up(CrustaceanMeters* meters) {
	meters->collection->currentTimeBytes = 0;
}

void crustacean_meter_release(CrustaceanListedMetric* meter) {
	delete meter;
}
CrustaceanMeterIdentity crustacean_meter_identity(CrustaceanListedMetric* meter) {
	const MetricNameRef& name = meter->metric->metricName;
	return { toCrustacean(name.name), toCrustacean(name.type), toCrustacean(name.id) };
}
CrustaceanMeterStage crustacean_meter_stage(CrustaceanListedMetric* meter) {
	if (!meter->metric->pCollection) {
		return CrustaceanMeterStage::Unused;
	}
	return meter->metric->enabled ? CrustaceanMeterStage::Recording : CrustaceanMeterStage::Idle;
}
void crustacean_meter_silence(CrustaceanListedMetric* meter) {
	meter->metric->setConfig(false);
}
void crustacean_meter_record(CrustaceanListedMetric* meter, int32_t leastLevel) {
	meter->metric->setConfig(true, leastLevel);
}
void crustacean_meter_flush(CrustaceanListedMetric* meter,
                            CrustaceanKey space,
                            CrustaceanKey address,
                            uint64_t roll,
                            CrustaceanMeterPage* page) {
	meter->metric->flushData(meterKey(meter, space, address), roll, page->batch);
}
int32_t crustacean_meter_enrolled(CrustaceanListedMetric* meter) {
	return meter->metric->registered;
}
void crustacean_meter_enroll(CrustaceanListedMetric* meter,
                             CrustaceanKey space,
                             CrustaceanKey address,
                             CrustaceanCollector<CrustaceanKey> visit) {
	std::vector<Standalone<StringRef>> keys;
	meter->metric->registerFields(meterKey(meter, space, address), keys);
	meter->metric->registered = true;
	for (const Standalone<StringRef>& key : keys) {
		visit(toCrustacean(key));
	}
}

CrustaceanMeterPage* crustacean_meter_page_open() {
	return new CrustaceanMeterPage;
}
void crustacean_meter_page_close(CrustaceanMeterPage* page) {
	delete page;
}
size_t crustacean_meter_page_unfinished(CrustaceanMeterPage* page) {
	return page->batch.scope.callbacks.size();
}
CrustaceanOperation* crustacean_meter_page_resume(CrustaceanMeterPage* page,
                                                  size_t index,
                                                  CrustaceanBackupTransaction* transaction) {
	page->reader.transaction = toReadYourWrites(transaction);
	return toOperation(guarded([&] { return page->batch.scope.callbacks[index](&page->reader, &page->batch.scope); }));
}
void crustacean_meter_page_entries(CrustaceanMeterPage* page, CrustaceanCollector<CrustaceanMeterEntry> visit) {
	for (KeyWithWriter& insert : page->batch.scope.inserts) {
		visit({ toCrustacean(insert.key), toCrustacean(insert.value()), CrustaceanMeterManner::Set });
	}
	for (KeyWithWriter& append : page->batch.scope.appends) {
		visit({ toCrustacean(append.key), toCrustacean(append.value()), CrustaceanMeterManner::Append });
	}
	for (const auto& update : page->batch.scope.updates) {
		visit({ toCrustacean(update.first), toCrustacean(update.second), CrustaceanMeterManner::Set });
	}
}

void crustacean_metric_line_close(CrustaceanMetricLine* line) {
	delete line;
}
CrustaceanMetricModel crustacean_metric_line_model(CrustaceanMetricLine* line) {
	return line->model;
}
double crustacean_metric_line_interval() {
	return FLOW_KNOBS->METRICS_EMISSION_INTERVAL;
}
CrustaceanOutcome crustacean_metric_line_state(CrustaceanMetricLine* line) {
	return attempted([&] {
		return MetricCollection::getMetricCollection() && line->socket.isReady() &&
		       line->socket.get()->native_handle() != -1;
	});
}
void crustacean_metric_line_sums(CrustaceanCollector<CrustaceanMetricSeries> visit) {
	for (const auto& [_, sum] : MetricCollection::getMetricCollection()->sumMap) {
		visitSeries(sum.name, sum.points, sum.aggregation, sum.isMonotonic, visit);
	}
}
void crustacean_metric_line_gauges(CrustaceanCollector<CrustaceanMetricSeries> visit) {
	for (const auto& [_, gauge] : MetricCollection::getMetricCollection()->gaugeMap) {
		visitSeries(gauge.name, gauge.points, OTEL::AGGREGATION_TEMPORALITY_UNSPECIFIED, false, visit);
	}
}
void crustacean_metric_line_histograms(CrustaceanCollector<CrustaceanMetricHistogram> visit) {
	for (const auto& [_, histogram] : MetricCollection::getMetricCollection()->histMap) {
		const auto attributes = metricAttributes(histogram.points);
		std::vector<CrustaceanMetricDistribution> points;
		for (const OTEL::HistogramDataPoint& point : histogram.points) {
			points.push_back({ point.errorGuarantee,
			                   metricItems(attributes[points.size()]),
			                   point.startTime,
			                   point.recordTime,
			                   point.count,
			                   point.sum,
			                   point.min,
			                   point.max,
			                   metricItems(point.buckets),
			                   uint8_t(point.flags) });
		}
		visit({ metricText(histogram.name), metricItems(points), uint8_t(histogram.aggregation) });
	}
}
void crustacean_metric_line_messages(CrustaceanCollector<CrustaceanKey> visit) {
	for (const std::string& message : MetricCollection::getMetricCollection()->statsd_message) {
		visit(metricText(message));
	}
}
int64_t crustacean_metric_line_send(CrustaceanMetricLine* line, CrustaceanKey packet) {
	const StringRef bytes = toRef(packet);
	::send(line->socket.get()->native_handle(), bytes.begin(), bytes.size(), MSG_DONTWAIT);
	return errno;
}
void crustacean_metric_line_forget(CrustaceanMetricLedger ledger) {
	MetricCollection* metrics = MetricCollection::getMetricCollection();
	switch (ledger) {
	case CrustaceanMetricLedger::Gauges:
		return metrics->gaugeMap.clear();
	case CrustaceanMetricLedger::Sums:
		return metrics->sumMap.clear();
	case CrustaceanMetricLedger::Histograms:
		return metrics->histMap.clear();
	case CrustaceanMetricLedger::Messages:
		return metrics->statsd_message.clear();
	}
}
}

namespace {

std::unique_ptr<CrustaceanMetricLine> openMetricLine(MetricsDataModel model) {
	const bool isStatsd = model == MetricsDataModel::STATSD;
	const std::string& address = isStatsd ? FLOW_KNOBS->STATSD_UDP_EMISSION_ADDR : FLOW_KNOBS->OTEL_UDP_EMISSION_ADDR;
	const int port = isStatsd ? FLOW_KNOBS->STATSD_UDP_EMISSION_PORT : FLOW_KNOBS->OTEL_UDP_EMISSION_PORT;
	auto line = std::make_unique<CrustaceanMetricLine>();
	line->model = isStatsd ? CrustaceanMetricModel::Statsd : CrustaceanMetricModel::Otlp;
	line->socket =
	    INetworkConnections::net()->createUDPSocket(NetworkAddress::parse(address + ":" + std::to_string(port)));
	return line;
}

} // namespace

Future<Void> runMetrics(Future<Database> const& database, Key const& prefix) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_meters_keep(new CrustaceanMeters{ database }, toCrustacean(prefix), completion);
	});
}

Future<Void> runMetrics() {
	return guarded([]() -> Future<Void> {
		const MetricsDataModel model = knobToMetricModel(FLOW_KNOBS->METRICS_DATA_MODEL);
		std::unique_ptr<CrustaceanMetricLine> line = openMetricLine(model);
		if (model == MetricsDataModel::NONE) {
			return Void();
		}
		line = openMetricLine(model);
		line->receiver = g_network->isSimulated() ? startMetricsSimulationServer(model) : Future<Void>(Void());
		return CrustaceanActor<Void>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_metrics_emit(line.release(), completion); });
	});
}
