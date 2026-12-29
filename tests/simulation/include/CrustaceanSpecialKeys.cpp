#include "CrustaceanSpecialKeys.h"
#include "CrustaceanMarks.h"
#include "fdbclient/GlobalConfig.actor.h"
#include "fdbclient/ProcessInterface.h"
#include "fdbrpc/WellKnownEndpoints.h"
#include "fdbclient/Knobs.h"
#include "fdbclient/StatusClient.h"
#include "fdbclient/json_spirit/json_spirit_writer_template.h"
#include "fdbrpc/genericactors.actor.h"
#include "flow/actorcompiler.h"

struct CrustaceanSpecialLimits {
	int32_t rows, minRows, bytes;
};
struct CrustaceanSpecialRegion {
	CrustaceanSpan span;
	void* module;
	int32_t remote, tenants;
};
struct CrustaceanSpecialSection {
	CrustaceanSpan span;
	int32_t assigned;
};
struct CrustaceanSpecialDraft {
	CrustaceanSpan span;
	int32_t state;
	CrustaceanKey value;
};
struct CrustaceanSpecialShard {
	CrustaceanKey begin;
	int64_t bytes, bytesPerKilosecond;
};
struct CrustaceanSpecialSetting {
	CrustaceanKey name;
	int32_t kind;
	CrustaceanKey text;
	int64_t integer;
	double real;
};
struct CrustaceanLineageQuestion {
	CrustaceanAddress host;
	int32_t states[2];
	int64_t moments[2];
};
struct CrustaceanSpecialSelector {
	CrustaceanKey key;
	int32_t offset;
};
struct CrustaceanSpecialRow {
	CrustaceanKey key, value;
};
template <class T>
struct CrustaceanSpecialItems {
	const T* first;
	size_t count;
};
struct CrustaceanSpecialRead {
	CrustaceanSpecialItems<CrustaceanSpecialRegion> regions;
	CrustaceanSpecialItems<CrustaceanSpecialSection> sections;
	CrustaceanSpan whole;
	CrustaceanSpecialSelector begin, end;
	CrustaceanSpecialLimits limits;
	int32_t relaxed, tenant, reverse;
};
struct CrustaceanSpecialTenantLimits {
	int64_t tenants, tombstoneVersions;
};
struct CrustaceanSpecialWriting {
	CrustaceanSpecialItems<CrustaceanSpecialRegion> regions;
	int32_t tenant, permitted;
};

template <>
struct CrustaceanDecoded<RangeResult> {
	static RangeResult decode(uint64_t value) { return crustaceanTakeResult<RangeResult>(value); }
};
template <>
struct CrustaceanDecoded<Optional<std::string>> {
	static Optional<std::string> decode(uint64_t value) {
		return value ? crustaceanTakeResult<std::string>(value) : Optional<std::string>();
	}
};

Future<RangeResult> getWorkerInterfaces(Reference<IClusterConnectionRecord> const& clusterRecord);
Future<bool> verifyInterfaceActor(Reference<FlowLock> const& connectLock, ClientWorkerInterface const& workerInterf);

extern "C" {
uint64_t crustacean_special_range_read(ReadYourWritesTransaction*, const CrustaceanSpecialRead*, CrustaceanCompletion);
uint64_t crustacean_special_commit_all(ReadYourWritesTransaction*,
                                       const CrustaceanSpecialWriting*,
                                       CrustaceanSpan whole,
                                       CrustaceanCompletion);
int32_t crustacean_special_writer_of(ReadYourWritesTransaction*,
                                     const CrustaceanSpecialWriting*,
                                     CrustaceanKey,
                                     CrustaceanKey,
                                     SpecialKeyRangeRWImpl**);
int32_t crustacean_special_writer_at(ReadYourWritesTransaction*,
                                     const CrustaceanSpecialWriting*,
                                     CrustaceanKey,
                                     SpecialKeyRangeRWImpl**);
int32_t crustacean_special_writer_over(ReadYourWritesTransaction*,
                                       const CrustaceanSpecialWriting*,
                                       CrustaceanSpan,
                                       SpecialKeyRangeRWImpl**);
uint64_t crustacean_special_module_read(CrustaceanSpecialModule,
                                        ReadYourWritesTransaction*,
                                        CrustaceanSpan,
                                        CrustaceanCompletion);
uint64_t crustacean_special_module_commit(CrustaceanSpecialModule, ReadYourWritesTransaction*, CrustaceanCompletion);
uint64_t crustacean_special_tenants_read(ReadYourWritesTransaction*, CrustaceanSpan, int32_t rows, CrustaceanCompletion);
uint64_t crustacean_special_tenants_commit(ReadYourWritesTransaction*,
                                           CrustaceanSpan,
                                           CrustaceanSpecialTenantLimits,
                                           int32_t mostRemoved,
                                           CrustaceanCompletion);
RangeResult* crustacean_special_overlay(ReadYourWritesTransaction*,
                                        CrustaceanSpan,
                                        CrustaceanSpecialItems<CrustaceanSpecialRow>);
}

namespace {

KeyRange ownedRange(const CrustaceanSpan& span) {
	return KeyRangeRef(toRef(span.begin), toRef(span.end));
}

template <class T>
CrustaceanSpecialItems<T> itemsOf(const std::vector<T>& items) {
	return { items.data(), items.size() };
}

template <class Module>
std::vector<CrustaceanSpecialRegion> regionsOf(KeyRangeMap<Module*>& modules) {
	std::vector<CrustaceanSpecialRegion> regions;
	for (auto& region : modules.ranges()) {
		Module* const module = region.value();
		regions.push_back({ toManagementSpan(region.range()),
		                    module,
		                    module != nullptr && module->isAsync(),
		                    module != nullptr && module->supportsTenants() });
	}
	return regions;
}

CrustaceanSpecialSelector toSelector(const KeySelector& selector) {
	return { toCrustacean(selector.getKey()), selector.offset };
}

template <class Seek>
SpecialKeyRangeRWImpl* soughtWriter(SpecialKeySpace* space, ReadYourWritesTransaction* ryw, Seek seek) {
	const auto regions = regionsOf(space->getRWImpls());
	const CrustaceanSpecialWriting writing{ itemsOf(regions),
		                                    ryw->getTenant().present(),
		                                    ryw->specialKeySpaceChangeConfiguration() };
	SpecialKeyRangeRWImpl* module = nullptr;
	const int32_t code = seek(&writing, &module);
	if (code != error_code_success) {
		throw Error(code);
	}
	return module;
}

CrustaceanSpecialDraft toDraft(const KeyRangeRef& range, const std::pair<bool, Optional<Value>>& entry) {
	const bool set = entry.first && entry.second.present();
	return { toManagementSpan(range),
		     set ? 2 : int32_t(entry.first),
		     toCrustacean(set ? StringRef(entry.second.get()) : StringRef()) };
}

CrustaceanSpecialSetting toSetting(const KeyRef& name, const std::any& value) {
	const CrustaceanKey key = toCrustacean(name);
	if (value.type() == typeid(StringRef)) {
		return { key, 0, toCrustacean(std::any_cast<StringRef>(value)), 0, 0 };
	}
	if (value.type() == typeid(int64_t)) {
		return { key, 1, {}, std::any_cast<int64_t>(value), 0 };
	}
	if (value.type() == typeid(bool)) {
		return { key, 2, {}, std::any_cast<bool>(value), 0 };
	}
	if (value.type() == typeid(float)) {
		return { key, 3, {}, 0, std::any_cast<float>(value) };
	}
	ASSERT(value.type() == typeid(double));
	return { key, 3, {}, 0, std::any_cast<double>(value) };
}

Value packedHealth(const HealthMetrics& metrics) {
	if (CLIENT_BUGGIFY) {
		return Value();
	}
	BinaryWriter writer(Unversioned());
	writer << int32_t(metrics.batchLimited) << metrics.tpsLimit << metrics.worstStorageDurabilityLag
	       << metrics.limitingStorageDurabilityLag << metrics.worstStorageQueue << metrics.limitingStorageQueue
	       << metrics.worstTLogQueue << int32_t(metrics.tLogQueue.size());
	for (const auto& [id, queue] : metrics.tLogQueue) {
		writer << id.first() << id.second() << queue;
	}
	writer << int32_t(metrics.storageStats.size());
	for (const auto& [id, storage] : metrics.storageStats) {
		writer << id.first() << id.second() << storage.storageDurabilityLag << storage.storageQueue << storage.cpuUsage
		       << storage.diskUsage;
	}
	return writer.toValue();
}

Value packedReplies(const std::vector<bool>& replies) {
	std::string packed;
	std::transform(replies.begin(), replies.end(), std::back_inserter(packed), [](bool reply) { return char(reply); });
	return Value(StringRef(packed));
}

Value packedSamples(const ActorLineageReply& reply) {
	BinaryWriter writer(Unversioned());
	writer << int32_t(reply.samples.size());
	for (const SerializedSample& sample : reply.samples) {
		writer << sample.time << int32_t(sample.data.size());
		for (const auto& [state, data] : sample.data) {
			writer << int32_t(state) << StringRef(data);
		}
	}
	return writer.toValue();
}

Future<Value> sampledLineage(const CrustaceanLineageQuestion& question) {
	RequestStream<GetProcessInterfaceRequest> greeting(
	    Endpoint::wellKnown({ toNetworkAddress(question.host) }, WLTOKEN_PROCESS));
	ActorLineageRequest request;
	request.waitStateStart = WaitState(question.states[0]);
	request.waitStateEnd = WaitState(question.states[1]);
	request.timeStart = question.moments[0];
	request.timeEnd = question.moments[1];
	return mapAsync(retryBrokenPromise(greeting, GetProcessInterfaceRequest{}),
	                [request](const ProcessInterface& process) {
		                return map(holdWhile(process, process.actorLineage.getReply(request)), &packedSamples);
	                });
}

} // namespace

inline uint64_t encode(const StatusObject& status) {
	return reinterpret_cast<uint64_t>(new std::string(
	    json_spirit::write_string(json_spirit::mValue(status), json_spirit::Output_options::raw_utf8)));
}
inline uint64_t encode(const Standalone<VectorRef<DDMetricsRef>>& shards) {
	return reinterpret_cast<uint64_t>(new Standalone<VectorRef<DDMetricsRef>>(shards));
}
inline uint64_t encode(const Optional<std::string>& refusal) {
	return reinterpret_cast<uint64_t>(new Optional<std::string>(refusal));
}

extern "C" {

DatabaseContext* crustacean_session_database(ReadYourWritesTransaction* session) {
	return toCrustacean(session->getDatabase());
}
CrustaceanBackupTransaction* crustacean_session_transaction(ReadYourWritesTransaction* session) {
	return toBackupTransaction(&session->getTransaction());
}
CrustaceanOutcome crustacean_session_claim(ReadYourWritesTransaction* session, int32_t privilege) {
	return attempted([&] { session->setOption(crustaceanOption(privilege)); });
}
int32_t crustacean_session_is_raw(ReadYourWritesTransaction* session) {
	return session->readYourWritesDisabled();
}
void crustacean_session_drafts(ReadYourWritesTransaction* session,
                               CrustaceanSpan span,
                               CrustaceanCollector<CrustaceanSpecialDraft> drafts) {
	const KeyRange range = ownedRange(span);
	for (auto& draft : session->getSpecialKeySpaceWriteMap().containedRanges(range)) {
		drafts(toDraft(draft.range(), draft.value()));
	}
}
void crustacean_session_draft(ReadYourWritesTransaction* session,
                              CrustaceanKey key,
                              CrustaceanCollector<CrustaceanSpecialDraft> drafts) {
	auto draft = session->getSpecialKeySpaceWriteMap().rangeContaining(toRef(key));
	drafts(toDraft(draft->range(), draft->value()));
}
void crustacean_session_complain(ReadYourWritesTransaction* session, CrustaceanKey refusal) {
	session->setSpecialKeySpaceErrorMsg(toRef(refusal).toString());
}
ClusterConnectionString* crustacean_session_connection(ReadYourWritesTransaction* session) {
	return new ClusterConnectionString(session->getDatabase()->getConnectionRecord()->getConnectionString());
}
CrustaceanOperation* crustacean_session_status(ReadYourWritesTransaction* session) {
	return toOperation(guarded([&] { return StatusClient::statusFetcher(session->getDatabase()); }));
}
void crustacean_session_take_status(std::string* status, CrustaceanCollector<CrustaceanKey> text) {
	const std::unique_ptr<std::string> owned(status);
	text(toCrustacean(StringRef(*owned)));
}
CrustaceanOperation* crustacean_session_is_safe(ReadYourWritesTransaction* session,
                                                CrustaceanManagementAddresses servers) {
	return toOperation(guarded([&] {
		std::vector<AddressExclusion> exclusions;
		std::transform(servers.first, servers.first + servers.count, std::back_inserter(exclusions), &toExclusion);
		return checkSafeExclusions(session->getDatabase(), exclusions);
	}));
}
CrustaceanOperation* crustacean_session_shards(ReadYourWritesTransaction* session, CrustaceanSpan span) {
	return toOperation(guarded([&] {
		return waitDataDistributionMetricsList(session->getDatabase(), ownedRange(span), CLIENT_KNOBS->TOO_MANY);
	}));
}
void crustacean_session_take_shards(Standalone<VectorRef<DDMetricsRef>>* found,
                                    CrustaceanCollector<CrustaceanSpecialShard> shards) {
	const std::unique_ptr<Standalone<VectorRef<DDMetricsRef>>> owned(found);
	for (const DDMetricsRef& shard : *owned) {
		shards({ toCrustacean(shard.beginKey), shard.shardBytes, shard.shardBytesPerKSecond });
	}
}
CrustaceanOperation* crustacean_session_health(ReadYourWritesTransaction* session, int32_t extent) {
	return toOperation(
	    guarded([&] { return map(session->getDatabase()->getHealthMetrics(extent != 0), &packedHealth); }));
}
CrustaceanOperation* crustacean_session_workers(ReadYourWritesTransaction* session) {
	return toOperation(guarded([&]() -> Future<RangeResult> {
		const Database database = session->getDatabase();
		return database.getPtr() && database->getConnectionRecord()
		           ? getWorkerInterfaces(database->getConnectionRecord())
		           : Future<RangeResult>(RangeResult());
	}));
}
CrustaceanOperation* crustacean_session_knock(CrustaceanSpecialItems<CrustaceanKey> listings) {
	return toOperation(guarded([&] {
		const auto connectLock = makeReference<FlowLock>(CLIENT_KNOBS->CLI_CONNECT_PARALLELISM);
		std::vector<Future<bool>> replies;
		std::for_each(listings.first, listings.first + listings.count, [&](const CrustaceanKey& listing) {
			replies.push_back(verifyInterfaceActor(
			    connectLock, BinaryReader::fromStringRef<ClientWorkerInterface>(toRef(listing), IncludeVersion())));
		});
		return map(getAll(replies), &packedReplies);
	}));
}
CrustaceanOperation* crustacean_session_lineage(CrustaceanLineageQuestion question) {
	return toOperation(guarded([&] { return sampledLineage(question); }));
}
void crustacean_session_settings(ReadYourWritesTransaction* session,
                                 CrustaceanCollector<CrustaceanSpecialSetting> settings) {
	const KeyRangeRef everything(""_sr, "\xff\xff\xff"_sr);
	for (const auto& [name, setting] : session->getDatabase()->globalConfig->get(everything)) {
		if (setting.isValid() && setting->value.has_value()) {
			settings(toSetting(name, setting->value));
		}
	}
}
CrustaceanOutcome crustacean_session_revise(ReadYourWritesTransaction* session,
                                            CrustaceanSpecialItems<CrustaceanSpecialRow> insertions,
                                            CrustaceanSpecialItems<CrustaceanSpan> clears) {
	return attempted([&] {
		Standalone<VectorRef<KeyValueRef>> inserted;
		Standalone<VectorRef<KeyRangeRef>> cleared;
		std::for_each(insertions.first, insertions.first + insertions.count, [&](const CrustaceanSpecialRow& row) {
			inserted.push_back_deep(inserted.arena(), KeyValueRef(toRef(row.key), toRef(row.value)));
		});
		std::for_each(clears.first, clears.first + clears.count, [&](const CrustaceanSpan& span) {
			cleared.push_back_deep(cleared.arena(), KeyRangeRef(toRef(span.begin), toRef(span.end)));
		});
		GlobalConfig::applyChanges(session->getTransaction(), inserted, cleared);
	});
}
int32_t crustacean_session_address(CrustaceanKey text, CrustaceanCollector<CrustaceanAddress> address) {
	try {
		address(toCrustacean(NetworkAddress::parse(toRef(text).toString())));
		return error_code_success;
	} catch (Error& error) {
		return error.code();
	}
}
CrustaceanOperation* crustacean_session_reset(ReadYourWritesTransaction* session) {
	return toOperation(session->resetFuture());
}
void crustacean_special_range(SpecialKeyRangeReadImpl* module, CrustaceanCollector<CrustaceanSpan> range) {
	range(toManagementSpan(module->getKeyRange()));
}
CrustaceanOperation* crustacean_special_read(SpecialKeyRangeReadImpl* module,
                                             ReadYourWritesTransaction* session,
                                             CrustaceanSpan span,
                                             CrustaceanSpecialLimits limits) {
	return toOperation(guarded([&] {
		const KeyRange range = ownedRange(span);
		GetRangeLimits hint(limits.rows, limits.bytes);
		hint.minRows = limits.minRows;
		return holdWhile(range, module->getRange(session, range, hint));
	}));
}
CrustaceanOperation* crustacean_special_commit(SpecialKeyRangeRWImpl* module, ReadYourWritesTransaction* session) {
	return toOperation(guarded([&] { return module->commit(session); }));
}
void crustacean_special_take_refusal(Optional<std::string>* refusal, CrustaceanCollector<CrustaceanKey> text) {
	const std::unique_ptr<Optional<std::string>> owned(refusal);
	if (owned->present()) {
		text(toCrustacean(StringRef(owned->get())));
	}
}
std::string* crustacean_special_keep_refusal(CrustaceanKey text) {
	return new std::string(toRef(text).toString());
}
RangeResult* crustacean_special_keep_page(CrustaceanSpecialItems<CrustaceanSpecialRow> rows,
                                          int32_t more,
                                          int32_t readToBegin,
                                          int32_t readThroughEnd) {
	auto page = std::make_unique<RangeResult>();
	std::for_each(rows.first, rows.first + rows.count, [&](const CrustaceanSpecialRow& row) {
		page->push_back_deep(page->arena(), KeyValueRef(toRef(row.key), toRef(row.value)));
	});
	page->more = more;
	page->readToBegin = readToBegin;
	page->readThroughEnd = readThroughEnd;
	return page.release();
}
}

Future<RangeResult> crustaceanSpecialRange(SpecialKeySpace* space,
                                           ReadYourWritesTransaction* ryw,
                                           const KeySelector& begin,
                                           const KeySelector& end,
                                           GetRangeLimits limits,
                                           Reverse reverse) {
	const auto regions = regionsOf(space->getReadImpls());
	std::vector<CrustaceanSpecialSection> sections;
	for (auto& section : space->getModules().ranges()) {
		sections.push_back(
		    { toManagementSpan(section.range()), section.value() != SpecialKeySpace::MODULE::UNKNOWN });
	}
	const CrustaceanSpecialRead read{ itemsOf(regions),
		                              itemsOf(sections),
		                              toManagementSpan(space->getKeyRange()),
		                              toSelector(begin),
		                              toSelector(end),
		                              { limits.rows, limits.minRows, limits.bytes },
		                              ryw->specialKeySpaceRelaxed(),
		                              ryw->getTenant().present(),
		                              reverse };
	return crustaceanManaged<RangeResult>(crustacean_special_range_read, ryw, &read);
}

Future<Void> crustaceanSpecialCommit(SpecialKeySpace* space, ReadYourWritesTransaction* ryw) {
	const auto regions = regionsOf(space->getRWImpls());
	const CrustaceanSpecialWriting writing{ itemsOf(regions), ryw->getTenant().present(), true };
	return crustaceanManaged<Void>(crustacean_special_commit_all, ryw, &writing, toManagementSpan(specialKeys));
}

SpecialKeyRangeRWImpl* crustaceanSpecialWriter(SpecialKeySpace* space,
                                               ReadYourWritesTransaction* ryw,
                                               const KeyRef& key,
                                               const ValueRef& value) {
	return soughtWriter(space, ryw, [&](const CrustaceanSpecialWriting* writing, SpecialKeyRangeRWImpl** module) {
		return crustacean_special_writer_of(ryw, writing, toCrustacean(key), toCrustacean(value), module);
	});
}
SpecialKeyRangeRWImpl* crustaceanSpecialWriter(SpecialKeySpace* space,
                                               ReadYourWritesTransaction* ryw,
                                               const KeyRef& key) {
	return soughtWriter(space, ryw, [&](const CrustaceanSpecialWriting* writing, SpecialKeyRangeRWImpl** module) {
		return crustacean_special_writer_at(ryw, writing, toCrustacean(key), module);
	});
}
SpecialKeyRangeRWImpl* crustaceanSpecialWriter(SpecialKeySpace* space,
                                               ReadYourWritesTransaction* ryw,
                                               const KeyRangeRef& range) {
	return soughtWriter(space, ryw, [&](const CrustaceanSpecialWriting* writing, SpecialKeyRangeRWImpl** module) {
		return crustacean_special_writer_over(ryw, writing, toManagementSpan(range), module);
	});
}

RangeResult crustaceanSpecialOverlay(ReadYourWritesTransaction* ryw,
                                     const KeyRangeRef& range,
                                     const RangeResult& stored) {
	std::vector<CrustaceanSpecialRow> rows;
	std::transform(stored.begin(), stored.end(), std::back_inserter(rows), [](const KeyValueRef& row) {
		return CrustaceanSpecialRow{ toCrustacean(row.key), toCrustacean(row.value) };
	});
	const std::unique_ptr<RangeResult> merged(
	    crustacean_special_overlay(ryw, toManagementSpan(range), itemsOf(rows)));
	return *merged;
}

Future<RangeResult> crustaceanModuleRange(CrustaceanSpecialModule module,
                                          ReadYourWritesTransaction* ryw,
                                          const KeyRangeRef& range) {
	return crustaceanManaged<RangeResult>(crustacean_special_module_read, module, ryw, toManagementSpan(range));
}
Future<Optional<std::string>> crustaceanModuleCommit(CrustaceanSpecialModule module, ReadYourWritesTransaction* ryw) {
	return crustaceanManaged<Optional<std::string>>(crustacean_special_module_commit, module, ryw);
}

Future<RangeResult> crustaceanTenantRange(ReadYourWritesTransaction* ryw, const KeyRangeRef& range, int rows) {
	return crustaceanManaged<RangeResult>(crustacean_special_tenants_read, ryw, toManagementSpan(range), rows);
}
Future<Optional<std::string>> crustaceanTenantCommit(ReadYourWritesTransaction* ryw, const KeyRangeRef& range) {
	const CrustaceanSpecialTenantLimits limits{ CLIENT_KNOBS->MAX_TENANTS_PER_CLUSTER,
		                                        CLIENT_KNOBS->TENANT_TOMBSTONE_CLEANUP_INTERVAL *
		                                            CLIENT_KNOBS->VERSIONS_PER_SECOND };
	return crustaceanManaged<Optional<std::string>>(
	    crustacean_special_tenants_commit, ryw, toManagementSpan(range), limits, CLIENT_KNOBS->TOO_MANY);
}
