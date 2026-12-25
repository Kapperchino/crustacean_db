#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanCatalog.h"
#include "CrustaceanMemoryStore.h"
#include "fdbclient/CommitTransaction.h"
#include "fdbserver/ProxyCommitData.actor.h"

static_assert(sizeof(StringRef) == 12);
static_assert(sizeof(KeyRangeRef) == 24);

struct CrustaceanResolvers;
struct CrustaceanDispatch;
struct CrustaceanBatcher;
struct CrustaceanPipeline;
struct CrustaceanExpiry;
struct CrustaceanAssembly;
enum class CrustaceanPart : int32_t { New, Completing, Repeated, RepeatedAfterAll };

struct CrustaceanRanges {
	const KeyRangeRef* first;
	size_t count;
};
struct CrustaceanProxyIndexes {
	const uint32_t* first;
	size_t count;
};
struct CrustaceanReported {
	const int32_t* first;
	size_t count;
};
struct CrustaceanRulings {
	const CrustaceanKey* first;
	size_t count;
};
struct CrustaceanClaims {
	int64_t snapshot;
	CrustaceanRanges reads, writes;
};
struct CrustaceanHandout {
	size_t transaction;
	CrustaceanProxyIndexes reads, writes;
};
struct CrustaceanHandoutVisitor {
	void* context;
	void (*visit)(void* context, CrustaceanHandout);
};
struct CrustaceanReports {
	void* context;
	CrustaceanReported (*reported)(void* context, size_t resolver, size_t position);
	void (*conflicting)(void* context, uint32_t read);
};

struct CrustaceanBatchLimits {
	size_t transactions;
	int64_t desiredBytes, longestTransaction;
	double intervalFromIdle, triggerDelay;
};
enum class CrustaceanFullness : int32_t { Accepting, Full };
enum class CrustaceanPosition : int32_t { Anywhere, First };
enum class CrustaceanStep : int32_t { Open, Join, Replace };
enum class CrustaceanUrgency : int32_t { Now, Within };
struct CrustaceanPipelineLimits {
	int64_t window, committed;
	size_t buckets;
	double longestDelay, longestOperation, growth;
	double shortestInterval, longestInterval, latencyFraction, weight;
};
struct CrustaceanIdempotencyKey {
	int64_t version;
	uint8_t batch;
};
enum class CrustaceanVerdict : int32_t { Keep, Clear, Miscounted };
enum class CrustaceanResidence : int32_t { Unknown, Settled, Upgraded, Founding, Moved, Unlisted };
struct CrustaceanRejoin {
	CrustaceanResidence residence;
	CrustaceanProxyTag tag, offered;
};
enum class CrustaceanBreachKind : int32_t { None, Key, ClearEnd, Stamp, Read, Write };
struct CrustaceanBreach {
	CrustaceanBreachKind kind;
	int32_t offset;
	CrustaceanSpan keys;
};
struct CrustaceanLogLayout {
	int64_t versionsPerBlock;
	size_t partBytes;
};
struct CrustaceanArrival {
	CrustaceanStep step;
	double seconds;
};
struct CrustaceanTrigger {
	CrustaceanUrgency urgency;
	double seconds;
};

extern "C" {
size_t crustacean_stamp(uint8_t* text, size_t length, int64_t version, uint16_t batch);

CrustaceanResolvers* crustacean_resolvers_assigning_every_key(size_t count);
CrustaceanResolvers* crustacean_resolvers_sharing_system_keys(size_t count);
void crustacean_resolvers_destroy(CrustaceanResolvers*);
void crustacean_resolvers_reassign(CrustaceanResolvers*, CrustaceanSpan, int64_t since, size_t resolver);
void crustacean_resolvers_forget_before(CrustaceanResolvers*, int64_t horizon);
void crustacean_resolvers_assert_coalesced(const CrustaceanResolvers*);
size_t crustacean_resolvers_regions(const CrustaceanResolvers*);

CrustaceanDispatch* crustacean_dispatch_create(const CrustaceanResolvers*);
void crustacean_dispatch_destroy(CrustaceanDispatch*);
int32_t crustacean_dispatch_add(CrustaceanDispatch*, const CrustaceanResolvers*, CrustaceanClaims);
int32_t crustacean_dispatch_add_metadata(CrustaceanDispatch*, const CrustaceanResolvers*, CrustaceanClaims);
void crustacean_dispatch_handouts(const CrustaceanDispatch*, size_t resolver, CrustaceanHandoutVisitor);
void crustacean_dispatch_combine(const CrustaceanDispatch*, CrustaceanRulings, uint8_t* combined);
void crustacean_dispatch_conflicts(const CrustaceanDispatch*, size_t transaction, CrustaceanReports);

CrustaceanBreach crustacean_scope_breach(CrustaceanKey prefix,
                                         CrustaceanMutations,
                                         CrustaceanRanges reads,
                                         CrustaceanRanges writes);

void crustacean_log_parts(CrustaceanKey destination,
                          int64_t version,
                          CrustaceanLogLayout,
                          CrustaceanKey value,
                          void* context,
                          void (*visit)(void* context, CrustaceanKey key, CrustaceanKey value));

CrustaceanRejoin crustacean_rejoin(const CrustaceanStore*,
                                   CrustaceanProxyUid server,
                                   CrustaceanKey datacenter,
                                   void* context,
                                   void (*former)(void* context, int64_t until, const CrustaceanProxyTag&));

CrustaceanAssembly* crustacean_assembly_create();
void crustacean_assembly_destroy(CrustaceanAssembly*);
CrustaceanPart crustacean_assembly_receive(CrustaceanAssembly*, int64_t sequence);
CrustaceanPart crustacean_assembly_receive_last(CrustaceanAssembly*, int64_t sequence);

CrustaceanExpiry* crustacean_expiry_create();
void crustacean_expiry_destroy(CrustaceanExpiry*);
size_t crustacean_expiry_count(const CrustaceanExpiry*);
CrustaceanVerdict crustacean_expiry_expire(CrustaceanExpiry*, CrustaceanIdempotencyKey, double now);
CrustaceanVerdict crustacean_expiry_expect(CrustaceanExpiry*, CrustaceanIdempotencyKey, uint32_t count, double now);
void crustacean_expiry_purge(CrustaceanExpiry*, int64_t before);

CrustaceanBatcher* crustacean_batcher_create(CrustaceanBatchLimits);
void crustacean_batcher_destroy(CrustaceanBatcher*);
CrustaceanFullness crustacean_batcher_fullness(const CrustaceanBatcher*);
CrustaceanArrival crustacean_batcher_receive(CrustaceanBatcher*,
                                             double now,
                                             double interval,
                                             int64_t bytes,
                                             CrustaceanPosition);
CrustaceanTrigger crustacean_batcher_trigger(const CrustaceanBatcher*, double now);
void crustacean_batcher_send(CrustaceanBatcher*, double now);

CrustaceanPipeline* crustacean_pipeline_create(CrustaceanPipelineLimits);
void crustacean_pipeline_destroy(CrustaceanPipeline*);
void crustacean_pipeline_enter(CrustaceanPipeline*, int64_t batch);
void crustacean_pipeline_refuse(CrustaceanPipeline*, int64_t batch);
void crustacean_pipeline_assign(CrustaceanPipeline*, int64_t batch, int64_t version);
void crustacean_pipeline_release_versions(CrustaceanPipeline*, int64_t batch);
void crustacean_pipeline_process(CrustaceanPipeline*, int64_t batch);
int32_t crustacean_pipeline_is_crowded(const CrustaceanPipeline*, int64_t batch);
void crustacean_pipeline_log(CrustaceanPipeline*, int64_t batch);
void crustacean_pipeline_release_logging(CrustaceanPipeline*, int64_t batch);
void crustacean_pipeline_skip_logging(CrustaceanPipeline*, int64_t batch);
int32_t crustacean_pipeline_persist_needs_report(CrustaceanPipeline*, int64_t batch);
void crustacean_pipeline_observe_commit(CrustaceanPipeline*, int64_t version);
void crustacean_pipeline_answer(CrustaceanPipeline*, int64_t batch);
double crustacean_pipeline_delay(const CrustaceanPipeline*, size_t bucket, int64_t operations);
double crustacean_pipeline_learn(CrustaceanPipeline*, size_t bucket, int64_t operations, double seconds);
double crustacean_pipeline_interval(const CrustaceanPipeline*, double current, double latency);
}

template <class T, void (*Destroy)(T*)>
struct CrustaceanRelease {
	void operator()(T* handle) const { Destroy(handle); }
};
using CrustaceanResolversHandle =
    std::unique_ptr<CrustaceanResolvers, CrustaceanRelease<CrustaceanResolvers, crustacean_resolvers_destroy>>;
using CrustaceanDispatchHandle =
    std::unique_ptr<CrustaceanDispatch, CrustaceanRelease<CrustaceanDispatch, crustacean_dispatch_destroy>>;
using CrustaceanBatcherHandle =
    std::unique_ptr<CrustaceanBatcher, CrustaceanRelease<CrustaceanBatcher, crustacean_batcher_destroy>>;
using CrustaceanAssemblyHandle =
    std::unique_ptr<CrustaceanAssembly, CrustaceanRelease<CrustaceanAssembly, crustacean_assembly_destroy>>;
using CrustaceanExpiryHandle =
    std::unique_ptr<CrustaceanExpiry, CrustaceanRelease<CrustaceanExpiry, crustacean_expiry_destroy>>;
using CrustaceanPipelineHandle =
    std::unique_ptr<CrustaceanPipeline, CrustaceanRelease<CrustaceanPipeline, crustacean_pipeline_destroy>>;

inline CrustaceanPipelineHandle crustaceanPipeline(Version committed) {
	CrustaceanPipelineLimits limits;
	limits.window = SERVER_KNOBS->MAX_READ_TRANSACTION_LIFE_VERSIONS;
	limits.committed = committed;
	limits.buckets = SERVER_KNOBS->PROXY_COMPUTE_BUCKETS;
	limits.longestDelay = SERVER_KNOBS->MAX_PROXY_COMPUTE;
	limits.longestOperation = SERVER_KNOBS->MAX_COMPUTE_PER_OPERATION;
	limits.growth = SERVER_KNOBS->PROXY_COMPUTE_GROWTH_RATE;
	limits.shortestInterval = SERVER_KNOBS->COMMIT_TRANSACTION_BATCH_INTERVAL_MIN;
	limits.longestInterval = SERVER_KNOBS->COMMIT_TRANSACTION_BATCH_INTERVAL_MAX;
	limits.latencyFraction = SERVER_KNOBS->COMMIT_TRANSACTION_BATCH_INTERVAL_LATENCY_FRACTION;
	limits.weight = SERVER_KNOBS->COMMIT_TRANSACTION_BATCH_INTERVAL_SMOOTHER_ALPHA;
	return CrustaceanPipelineHandle(crustacean_pipeline_create(limits));
}

struct CrustaceanProxyCommitData : ProxyCommitData {
	using ProxyCommitData::ProxyCommitData;

	CrustaceanResolversHandle resolverMap;
	CrustaceanRegistry registry;
	CrustaceanPipelineHandle pipeline = crustaceanPipeline(committedVersion.get());
};

inline CrustaceanProxyCommitData& crustacean(ProxyCommitData* proxy) {
	return *static_cast<CrustaceanProxyCommitData*>(proxy);
}

inline CrustaceanSpan toCrustacean(const KeyRangeRef& range) {
	return { toCrustacean(range.begin), toCrustacean(range.end) };
}
inline CrustaceanRanges toCrustacean(const VectorRef<KeyRangeRef>& ranges) {
	return { ranges.begin(), size_t(ranges.size()) };
}

inline void crustaceanStamp(MutationRef& mutation,
                            StringRef MutationRef::*param,
                            Version version,
                            uint16_t transaction) {
	StringRef& text = mutation.*param;
	mutation.clearChecksumAndAccumulativeIndex();
	text = text.substr(0, crustacean_stamp(mutateString(text), text.size(), version, transaction));
	mutation.type = MutationRef::SetValue;
}
