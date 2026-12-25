#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanWindow.h"
#include "fdbserver/StorageMetrics.actor.h"

struct CrustaceanGauges;
struct CrustaceanRemovedSamples;

struct CrustaceanScales {
	double seconds, perKilosecond;
	int64_t written, operations, read, reads;
};
struct CrustaceanSampling {
	int64_t overhead, factor;
	double leastProbability;
};
struct CrustaceanWeight {
	double probability;
	int64_t amount;
	uint32_t sampled;
};
struct CrustaceanPrevious {
	int64_t amount;
	uint32_t known;
};
struct CrustaceanExpired {
	void* context;
	void (*receive)(void* context, CrustaceanKey key, StorageMetrics change);
};
struct CrustaceanStorageKeys {
	void* context;
	void (*receive)(void* context, CrustaceanKey key);
};
struct CrustaceanHot {
	CrustaceanSpan range;
	int64_t bytes;
	double read, reads;
};
struct CrustaceanDivision {
	CrustaceanSpan range;
	StorageMetrics limits, used, estimated;
	int64_t unlimited, leastBytes, leastWritten;
	double jitter;
	size_t mostSplits, longestKey;
	uint32_t splitByWrites, lastShard;
};
struct CrustaceanSplits {
	StorageMetrics used;
	uint32_t more;
};
static_assert(sizeof(StorageMetrics) == 40 && std::is_trivially_copyable_v<StorageMetrics>);

extern "C" {
CrustaceanGauges* crustacean_meters_open(CrustaceanScales);
void crustacean_meters_close(CrustaceanGauges*);
CrustaceanWeight crustacean_weigh(CrustaceanSampling, CrustaceanKey key, int64_t size);
CrustaceanPrevious crustacean_meters_sample(CrustaceanGauges*, CrustaceanKey key, CrustaceanWeight);
void crustacean_meters_restore(CrustaceanGauges*, CrustaceanKey key, int64_t amount);
CrustaceanRemovedSamples* crustacean_meters_forget(CrustaceanGauges*, CrustaceanSpan);
size_t crustacean_removed_release(CrustaceanRemovedSamples*, size_t most);
void crustacean_removed_close(CrustaceanRemovedSamples*);
int64_t crustacean_meters_bytes(const CrustaceanGauges*, CrustaceanSpan);
StorageMetrics crustacean_meters_load(const CrustaceanGauges*, CrustaceanSpan);
size_t crustacean_meters_reads_waiting(const CrustaceanGauges*);
StorageMetrics crustacean_meters_record(CrustaceanGauges*, CrustaceanKey key, StorageMetrics, double now);
void crustacean_meters_expire(CrustaceanGauges*, double now, CrustaceanExpired);
CrustaceanOutcome crustacean_meters_split(const CrustaceanGauges*,
                                          CrustaceanDivision,
                                          CrustaceanStorageKeys,
                                          CrustaceanSplits*);
void crustacean_meters_split_points(const CrustaceanGauges*, CrustaceanSpan, int64_t chunk, CrustaceanStorageKeys);
void crustacean_meters_hot_ranges(const CrustaceanGauges*,
                                  CrustaceanSpan,
                                  int32_t chunks,
                                  uint8_t measured,
                                  void* context,
                                  void (*receive)(void* context, CrustaceanHot));
}

class CrustaceanStorageMetrics : NonCopyable {
public:
	typedef std::vector<PromiseStream<StorageMetrics>> Watchers;
	KeyRangeMap<Watchers> waitMetricsMap;

	CrustaceanStorageMetrics()
	  : gauges(crustacean_meters_open({ SERVER_KNOBS->STORAGE_METRICS_AVERAGE_INTERVAL,
	                                    SERVER_KNOBS->STORAGE_METRICS_AVERAGE_INTERVAL_PER_KSECONDS,
	                                    int64_t(SERVER_KNOBS->BYTES_WRITTEN_UNITS_PER_SAMPLE),
	                                    int64_t(SERVER_KNOBS->IOPS_UNITS_PER_SAMPLE),
	                                    int64_t(SERVER_KNOBS->BYTES_READ_UNITS_PER_SAMPLE),
	                                    int64_t(SERVER_KNOBS->OPS_READ_UNITES_PER_SAMPLE) })) {}
	~CrustaceanStorageMetrics() { crustacean_meters_close(gauges); }

	static ByteSampleInfo weigh(KeyRef key, int64_t size) {
		CrustaceanWeight weight = crustacean_weigh({ SERVER_KNOBS->BYTE_SAMPLING_OVERHEAD,
		                                             SERVER_KNOBS->BYTE_SAMPLING_FACTOR,
		                                             SERVER_KNOBS->MIN_BYTE_SAMPLING_PROBABILITY },
		                                           toCrustacean(key),
		                                           size);
		return { weight.sampled != 0, size, weight.probability, weight.amount };
	}

	CrustaceanPrevious sample(KeyRef key, ByteSampleInfo const& info) {
		return crustacean_meters_sample(
		    gauges, toCrustacean(key), { info.probability, info.sampledSize, uint32_t(info.inSample) });
	}
	void sample(KeyRef key, int64_t amount) {
		crustacean_meters_sample(gauges, toCrustacean(key), { 1.0, amount, 1 });
	}
	void restore(KeyRef key, int64_t amount) { crustacean_meters_restore(gauges, toCrustacean(key), amount); }
	std::shared_ptr<CrustaceanRemovedSamples> forget(KeyRangeRef range) {
		return { crustacean_meters_forget(gauges, toSpan(range.begin, range.end)), crustacean_removed_close };
	}

	int64_t bytes(KeyRangeRef range) const {
		return crustacean_meters_bytes(gauges, toSpan(range.begin, range.end));
	}
	StorageMetrics getMetrics(KeyRangeRef const& range) const {
		return crustacean_meters_load(gauges, toSpan(range.begin, range.end));
	}
	size_t readsWaiting() const { return crustacean_meters_reads_waiting(gauges); }

	void notify(const Key& key, StorageMetrics& metrics) {
		ASSERT(metrics.bytes == 0);
		StorageMetrics seen = crustacean_meters_record(gauges, toCrustacean(key), metrics, now());
		if (!seen.allZero()) {
			tell(waitMetricsMap[key], seen);
		}
	}
	void notifyBytesReadPerKSecond(const Key& key, int64_t bytes) {
		StorageMetrics metrics;
		metrics.bytesReadPerKSecond = bytes;
		metrics.opsReadPerKSecond = 1;
		notify(key, metrics);
	}
	void notifyBytes(RangeMap<Key, Watchers, KeyRangeRef>::iterator shard, int64_t bytes) {
		ASSERT(shard.end() <= allKeys.end);
		StorageMetrics change;
		change.bytes = bytes;
		tell(shard.value(), change);
	}
	void notifyBytes(const KeyRef& key, int64_t bytes) {
		if (key < allKeys.end) {
			notifyBytes(waitMetricsMap.rangeContaining(key), bytes);
		}
	}
	void notifyNotReadable(KeyRangeRef keys) {
		for (auto& range : waitMetricsMap.intersectingRanges(keys)) {
			for (int i = 0; i < range.value().size(); i++) {
				range.value()[i].sendError(wrong_shard_server());
			}
		}
	}
	void poll() {
		crustacean_meters_expire(
		    gauges, now(), { this, [](void* context, CrustaceanKey key, StorageMetrics change) {
			                    auto watchers = static_cast<CrustaceanStorageMetrics*>(context)->waitMetricsMap[toRef(key)];
			                    tell(watchers, change);
		                    } });
	}

	Future<Void> waitMetrics(WaitMetricsRequest req, Future<Void> delay);

	void splitMetrics(SplitMetricsRequest req) const {
		try {
			req.reply.send(split(req));
		} catch (Error& e) {
			req.reply.sendError(e);
		}
	}

	SplitMetricsReply split(SplitMetricsRequest const& req) const {
		SplitMetricsReply reply;
		CrustaceanDivision division{ toSpan(req.keys.begin, req.keys.end),
			                         req.limits,
			                         req.used,
			                         req.estimated,
			                         StorageMetrics::infinity,
			                         req.minSplitBytes.present() ? req.minSplitBytes.get()
			                                                     : SERVER_KNOBS->MIN_SHARD_BYTES,
			                         int(SERVER_KNOBS->SHARD_SPLIT_BYTES_PER_KSEC),
			                         SERVER_KNOBS->SPLIT_JITTER_AMOUNT,
			                         size_t(SERVER_KNOBS->SPLIT_METRICS_MAX_ROWS),
			                         size_t(CLIENT_KNOBS->SPLIT_KEY_SIZE_LIMIT),
			                         uint32_t(SERVER_KNOBS->ENABLE_WRITE_BASED_SHARD_SPLIT),
			                         uint32_t(req.isLastShard) };
		CrustaceanSplits splits;
		CrustaceanStorageKeys keys{ &reply, [](void* context, CrustaceanKey key) {
			                           auto& found = static_cast<SplitMetricsReply*>(context)->splits;
			                           found.push_back_deep(found.arena(), toRef(key));
		                           } };
		demand(crustacean_meters_split(gauges, division, keys, &splits));
		reply.more = splits.more;
		reply.used = splits.used;
		return reply;
	}

	void getSplitPoints(SplitRangeRequest req, Optional<KeyRef> prefix) const {
		struct Points {
			SplitRangeReply reply;
			Optional<KeyRef> prefix;

			void add(KeyRef point) {
				reply.splitPoints.push_back_deep(reply.splitPoints.arena(),
				                                 prefix.present() ? point.removePrefix(prefix.get()) : point);
			}
		} points{ SplitRangeReply(), prefix };
		KeyRangeRef range = prefix.present() ? req.keys.withPrefix(prefix.get(), req.arena) : req.keys;
		crustacean_meters_split_points(
		    gauges, toSpan(range.begin, range.end), req.chunkSize, { &points, [](void* context, CrustaceanKey key) {
			                                                            static_cast<Points*>(context)->add(toRef(key));
		                                                            } });
		req.reply.send(points.reply);
	}

	void getReadHotRanges(ReadHotSubRangeRequest req) const {
		struct Heat {
			ReadHotSubRangeReply reply;

			void add(CrustaceanHot const& hot) {
				KeyRangeRef range(toRef(hot.range.begin), toRef(hot.range.end));
				reply.readHotRanges.push_back_deep(reply.readHotRanges.arena(),
				                                   ReadHotRangeWithMetrics(range, hot.bytes, hot.read, hot.reads));
			}
		} heat;
		ASSERT(req.type <= ReadHotSubRangeRequest::SplitType::READ_OPS);
		crustacean_meters_hot_ranges(gauges,
		                             toSpan(req.keys.begin, req.keys.end),
		                             req.chunkCount,
		                             req.type,
		                             &heat,
		                             [](void* context, CrustaceanHot hot) {
			                             static_cast<Heat*>(context)->add(hot);
		                             });
		req.reply.send(heat.reply);
	}

	void getStorageMetrics(GetStorageMetricsRequest req,
	                       StorageBytes storage,
	                       double bytesInputRate,
	                       int64_t versionLag,
	                       double lastUpdate,
	                       int64_t bytesDurable,
	                       int64_t bytesInput) const {
		GetStorageMetricsReply reply;
		reply.load = getMetrics(allKeys);
		if (storage.free < 1e9) {
			TraceEvent(SevWarn, "PhysicalDiskMetrics")
			    .suppressFor(60.0)
			    .detail("Free", storage.free)
			    .detail("Total", storage.total)
			    .detail("Available", storage.available)
			    .detail("Load", reply.load.bytes);
		}
		reply.available = throughput(storage.available);
		reply.capacity = throughput(storage.total);
		reply.bytesInputRate = bytesInputRate;
		reply.versionLag = versionLag;
		reply.lastUpdate = lastUpdate;
		reply.bytesDurable = bytesDurable;
		reply.bytesInput = bytesInput;
		req.reply.send(reply);
	}

private:
	static StorageMetrics throughput(int64_t bytes) {
		StorageMetrics metrics;
		metrics.bytes = bytes;
		metrics.iosPerKSecond = 10e6;
		metrics.bytesWrittenPerKSecond = 100e9;
		metrics.bytesReadPerKSecond = 100e9;
		return metrics;
	}

	static void tell(Watchers& watchers, StorageMetrics const& change) {
		for (int i = 0; i < watchers.size(); i++) {
			watchers[i].send(change);
		}
	}

	CrustaceanGauges* const gauges;
};
