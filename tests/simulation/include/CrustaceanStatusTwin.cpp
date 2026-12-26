#include "CrustaceanStatusTwin.h"

#ifdef CRUSTACEAN_SHADOW
#include <variant>
#include "fdbclient/ManagementAPI.actor.h"
#include "fdbclient/Schemas.h"
#include "fdbclient/SystemData.h"
#include "fdbserver/Knobs.h"

extern "C" void crustacean_status_rehearse(CrustaceanKey script, CrustaceanCollector<CrustaceanKey>);

namespace {

IRandom& chance() {
	return *deterministicRandom();
}

template <class T>
T anyOf(const std::vector<T>& choices) {
	return choices[chance().randomInt(0, choices.size())];
}

bool rarely() {
	return chance().random01() < 0.1;
}

std::string strangeNumber() {
	return anyOf<std::string>({ "",      "-",    "nan",   "inf",      "-inf", "inform", "in",
	                            "abc",   "-a",   "12x",   " 5",       "1e5",  "-3",     "0007",
	                            "1.5",   ".5",   "5.",    "-.e",      "0a",   "0e5",    "1.2.3",
	                            "3e+",   "5 ",   "+4",    "-001.0e2", "NaN",  "000.",   "99999999999999999999",
	                            "-0",    "1e-7", "1e400", "-1e400",   "--1",  "\n6",    "2147483648",
	                            "1.0a",  "-0.0", "INF",   "00",       "7e-3", "-in",    "-99999999999999999999" });
}

double strangeReal() {
	uint64_t bits = chance().randomUInt64();
	double raw;
	memcpy(&raw, &bits, sizeof(raw));
	double scaled = (chance().random01() - 0.5) * pow(10.0, chance().randomInt(-12, 13));
	return anyOf<double>({ raw,
	                       scaled,
	                       scaled,
	                       round(scaled),
	                       0.0,
	                       -0.0,
	                       999999.5,
	                       999999.4,
	                       0.0001,
	                       0.00001,
	                       100000.0,
	                       1000000.0,
	                       std::numeric_limits<double>::infinity(),
	                       -std::numeric_limits<double>::infinity(),
	                       std::numeric_limits<double>::quiet_NaN(),
	                       std::numeric_limits<double>::denorm_min(),
	                       std::numeric_limits<double>::max() });
}

std::string strangeText() {
	std::string text;
	int length = chance().randomInt(0, 12);
	for (int i = 0; i < length; i++) {
		text.push_back(chance().coinflip() ? char(chance().randomInt(0, 256)) : anyOf<char>({ '"', '\\', '\n', 'a' }));
	}
	return text;
}

std::string counterText() {
	double rate = rarely() ? 0 : chance().random01() * anyOf<double>({ 1, 100, 1e7 });
	return format("%g %g %lld", rate, chance().random01() * 50 - 1, (long long)chance().randomInt64(0, 1LL << 50));
}

enum class Act {
	Text,
	Int,
	Whole,
	Unsigned,
	Real,
	Flag,
	Verbatim,
	Tally,
	ReadInt,
	ReadWhole,
	ReadReal,
	OpenObject,
	OpenArray,
	Close,
	Absorb,
	End
};

class Rehearsal {
	using Draft = std::variant<JsonBuilderObject, JsonBuilderArray>;

public:
	explicit Rehearsal(const CrustaceanStatusTally& tally) : tally(tally) {}

	void play() {
		Act act = Act(chance().randomInt(0, int(Act::End)));
		if (act == Act::Verbatim && !std::holds_alternative<JsonBuilderObject>(drafts.back())) {
			return;
		}
		steps++;
		name = strangeText();
		writer << StringRef(name) << int32_t(act);
		perform(act);
	}

	void compare() {
		BinaryWriter script(AssumeVersion(defaultProtocolVersion));
		script << int32_t(steps);
		script.serializeBytes(writer.toValue());
		Value question = script.toValue();
		CrustaceanSection section;
		crustacean_status_rehearse(toCrustacean(question), { &section, [](void* section, CrustaceanKey answer) {
			                                                    *static_cast<CrustaceanSection*>(section) =
			                                                        CrustaceanSection::read(toRef(answer));
		                                                    } });
		CrustaceanStatement upstream, ported;
		std::visit([&](const auto& draft) { upstream.describe(draft); }, drafts.back());
		if (std::holds_alternative<JsonBuilderObject>(drafts.back())) {
			ported.describe(CrustaceanFragment<JsonBuilderObject>(section));
		} else {
			ported.describe(CrustaceanFragment<JsonBuilderArray>(section));
		}
		crustaceanCompare(upstream, ported);
	}

private:
	template <class T>
	void add(const T& value) {
		if (auto object = std::get_if<JsonBuilderObject>(&drafts.back())) {
			object->setKey(StringRef(name), value);
		} else {
			std::get<JsonBuilderArray>(drafts.back()).push_back(value);
		}
	}
	template <class T>
	void tell(const T& value) {
		writer << value;
		add(value);
	}
	template <class Read>
	void addRead(Read read) {
		std::string text = chance().coinflip() ? strangeNumber() : std::to_string(chance().randomInt64(-1000, 1000));
		writer << StringRef(text);
		TraceEventFields fields;
		fields.addField("N", std::string(text));
		try {
			add(read(fields));
		} catch (Error& error) {
			add(error.code());
		}
	}
	void enclose(const Draft& nested) {
		std::visit([&](const auto& draft) { add(draft); }, nested);
	}
	template <class Merge>
	void leave(Merge merge) {
		if (drafts.size() > 1) {
			Draft nested = drafts.back();
			drafts.pop_back();
			merge(nested);
		}
	}
	void absorb(const Draft& other) {
		if (other.index() != drafts.back().index()) {
			enclose(other);
		} else if (auto object = std::get_if<JsonBuilderObject>(&drafts.back())) {
			object->addContents(std::get<JsonBuilderObject>(other));
		} else {
			std::get<JsonBuilderArray>(drafts.back()).addContents(std::get<JsonBuilderArray>(other));
		}
	}

	void perform(Act act) {
		switch (act) {
		case Act::Text: {
			std::string text = strangeText();
			return tell(StringRef(text));
		}
		case Act::Int:
			return tell(int(chance().randomUInt32()));
		case Act::Whole:
			return tell(int64_t(chance().randomUInt64()));
		case Act::Unsigned:
			return tell(uint64_t(chance().randomUInt64()));
		case Act::Real:
			return tell(strangeReal());
		case Act::Flag:
			return tell(chance().coinflip());
		case Act::Verbatim: {
			std::string text = rarely() ? strangeText() : strangeNumber();
			writer << StringRef(text);
			std::get<JsonBuilderObject>(drafts.back()).setKeyRawNumber(StringRef(name), StringRef(text));
			return;
		}
		case Act::Tally: {
			std::vector<std::string> texts(chance().randomInt(0, 4));
			writer << int32_t(texts.size());
			for (auto& text : texts) {
				text = counterText();
				writer << StringRef(text);
			}
			return add(tally(texts));
		}
		case Act::ReadInt:
			return addRead([](const TraceEventFields& fields) { return fields.getInt("N"); });
		case Act::ReadWhole:
			return addRead([](const TraceEventFields& fields) { return fields.getInt64("N"); });
		case Act::ReadReal:
			return addRead([](const TraceEventFields& fields) { return fields.getDouble("N"); });
		case Act::OpenObject:
			drafts.push_back(JsonBuilderObject());
			return;
		case Act::OpenArray:
			drafts.push_back(JsonBuilderArray());
			return;
		case Act::Close:
			return leave([&](const Draft& nested) { enclose(nested); });
		case Act::Absorb:
			return leave([&](const Draft& nested) { absorb(nested); });
		case Act::End:
			return;
		}
	}

	const CrustaceanStatusTally& tally;
	BinaryWriter writer{ AssumeVersion(defaultProtocolVersion) };
	std::vector<Draft> drafts{ JsonBuilderObject() };
	std::string name;
	int steps = 0;
};

TraceEventFields fieldsOf(const std::vector<std::pair<std::string, std::string>>& pairs) {
	TraceEventFields fields;
	for (const auto& [name, value] : pairs) {
		fields.addField(std::string(name), std::string(value));
	}
	return fields;
}

std::string urgency() {
	int known = anyOf<int>({ SERVER_KNOBS->PRIORITY_TEAM_0_LEFT,
	                         SERVER_KNOBS->PRIORITY_TEAM_1_LEFT,
	                         SERVER_KNOBS->PRIORITY_TEAM_2_LEFT,
	                         SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY,
	                         SERVER_KNOBS->PRIORITY_POPULATE_REGION,
	                         SERVER_KNOBS->PRIORITY_MERGE_SHARD,
	                         SERVER_KNOBS->PRIORITY_TEAM_REDUNDANT,
	                         SERVER_KNOBS->PRIORITY_TEAM_CONTAINS_UNDESIRED_SERVER,
	                         SERVER_KNOBS->PRIORITY_TEAM_HEALTHY,
	                         SERVER_KNOBS->PRIORITY_PERPETUAL_STORAGE_WIGGLE,
	                         SERVER_KNOBS->PRIORITY_RECOVER_MOVE,
	                         1 });
	return std::to_string(known + (rarely() ? anyOf<int>({ -1, 1 }) : 0));
}

std::string amount() {
	return std::to_string(rarely() ? 0 : chance().randomSkewedUInt32(1, 1 << 30) * int64_t(chance().randomInt(1, 5000)));
}

TraceEventFields teamEvent(const char* kind, const char* primary) {
	return fieldsOf({ { "Type", kind },
	                  { "Primary", primary },
	                  { "TotalBytes", amount() },
	                  { "UnhealthyServers", std::to_string(chance().randomInt(0, 4)) },
	                  { "HighestPriority", urgency() } });
}

std::vector<TraceEventFields> soundDataEvents() {
	std::string shardSize = rarely() ? "-1" : amount();
	return {
		fieldsOf({ { "Type", "DDTrackerStarting" }, { "State", rarely() ? "Loading" : "Active" } }),
		fieldsOf({ { "Type", "DDTrackerStats" },
		           { "Shards", amount() },
		           { "TotalSizeBytes", amount() },
		           { "SystemSizeBytes", amount() } }),
		fieldsOf({ { "Type", "MovingData" },
		           { "InFlight", chance().coinflip() ? "0" : std::to_string(chance().randomInt(1, 50)) },
		           { "InQueue", std::to_string(chance().randomInt(0, 500)) },
		           { "AverageShardSize", shardSize },
		           { "HighestPriority", chance().coinflip() ? urgency() : "1000" },
		           { "BytesWritten", amount() } }),
		teamEvent("TotalDataInFlight", "1"),
		chance().coinflip() ? teamEvent("TotalDataInFlightRemote", "0") : TraceEventFields(),
	};
}

bool isCounter(const std::string& text) {
	return std::count(text.begin(), text.end(), ' ') == 2;
}

TraceEventFields damage(const TraceEventFields& fields) {
	TraceEventFields result;
	if (rarely()) {
		return result;
	}
	for (const auto& [name, value] : fields) {
		if (!rarely()) {
			result.addField(std::string(name), !isCounter(value) && rarely() ? strangeNumber() : std::string(value));
		}
	}
	return result;
}

Key placeName(const char* kind, int most) {
	return StringRef(format("%s%d", kind, chance().randomInt(0, most)));
}

NetworkAddress anyAddress() {
	return NetworkAddress(IPAddress(0x01010100 + chance().randomInt(0, 24)),
	                      chance().randomInt(1, 3),
	                      false,
	                      chance().random01() < 0.2);
}

WorkerDetails anyWorker() {
	LocalityData locality(Optional<Standalone<StringRef>>(),
	                      Standalone<StringRef>(placeName("zone", 12)),
	                      Optional<Standalone<StringRef>>(),
	                      rarely() ? Optional<Standalone<StringRef>>() : placeName("dc", 5));
	WorkerInterface interface(locality);
	interface.tLog = RequestStream<InitializeTLogRequest>(Endpoint({ anyAddress() }, chance().randomUniqueID()));
	ProcessClass::ClassType type = anyOf<ProcessClass::ClassType>({ ProcessClass::UnsetClass,
	                                                                ProcessClass::TransactionClass,
	                                                                ProcessClass::LogClass,
	                                                                ProcessClass::StorageClass,
	                                                                ProcessClass::CoordinatorClass,
	                                                                ProcessClass::TesterClass });
	return WorkerDetails(interface, ProcessClass(type, ProcessClass::CommandLineSource), false, true);
}

template <class Make>
auto several(int least, int end, Make make) {
	std::vector<decltype(make())> items(chance().randomInt(least, end));
	for (auto& item : items) {
		item = make();
	}
	return items;
}

RegionInfo anyRegion() {
	RegionInfo region;
	region.dcId = placeName("dc", 5);
	region.priority = chance().randomInt(-1, 3);
	region.satelliteTLogReplicationFactor = chance().randomInt(0, 5);
	region.satelliteTLogWriteAntiQuorum = chance().randomInt(0, 2);
	region.satellites = several(0, 4, []() {
		SatelliteInfo satellite;
		satellite.dcId = placeName("dc", 5);
		return satellite;
	});
	return region;
}

DatabaseConfiguration anyConfiguration(const std::vector<WorkerDetails>& workers) {
	DatabaseConfiguration configuration;
	for (const auto& worker : workers) {
		if (rarely()) {
			NetworkAddress address = worker.interf.address();
			configuration.set(encodeExcludedServersKey(AddressExclusion(address.ip, address.port)), ""_sr);
		}
	}
	configuration.storageTeamSize = chance().randomInt(1, 6);
	configuration.tLogReplicationFactor = chance().randomInt(1, 6);
	configuration.tLogWriteAntiQuorum = chance().randomInt(0, 2);
	configuration.remoteTLogReplicationFactor = chance().randomInt(0, 5);
	configuration.usableRegions = chance().randomInt(1, 3);
	configuration.regions = several(0, 4, anyRegion);
	return configuration;
}

OptionalInterface<TLogInterface> anyLog() {
	if (rarely()) {
		return OptionalInterface<TLogInterface>(chance().randomUniqueID());
	}
	TLogInterface log(chance().randomUniqueID(), chance().randomUniqueID(), LocalityData());
	log.peekMessages = decltype(log.peekMessages)(Endpoint({ anyAddress() }, chance().randomUniqueID()));
	return OptionalInterface<TLogInterface>(log);
}

TLogSet anyLogSet() {
	TLogSet set;
	set.tLogs = several(0, 6, anyLog);
	set.tLogReplicationFactor = chance().randomInt(1, 6);
	set.tLogWriteAntiQuorum = chance().randomInt(0, 2);
	set.isLocal = chance().random01() < 0.7;
	set.locality = anyOf<int8_t>({ tagLocalitySatellite, 0, 1 });
	return set;
}

LogSystemConfig anyLogs() {
	LogSystemConfig logs(chance().randomInt(0, 1000));
	logs.tLogs = several(0, 5, anyLogSet);
	logs.recoveredAt = chance().coinflip() ? Optional<Version>(chance().randomInt64(0, 1LL << 50)) : Optional<Version>();
	logs.oldTLogs = several(0, 4, []() {
		OldTLogConf old;
		old.tLogs = several(0, 5, anyLogSet);
		old.epoch = chance().randomUInt64();
		old.epochBegin = chance().randomInt64(0, 1LL << 50);
		old.epochEnd = chance().randomInt64(0, 1LL << 50);
		return old;
	});
	return logs;
}

using Names = std::vector<const char*>;

std::string moderate() {
	return format("%g", chance().random01() * anyOf<double>({ 1, 50, 1e9 }));
}

template <class Make>
TraceEventFields eventWith(TraceEventFields event, const Names& names, Make make) {
	for (const char* name : names) {
		event.addField(std::string(name), make());
	}
	return event;
}

TraceEventFields damagedBeside(const TraceEventFields& event, const std::set<std::string>& spared) {
	TraceEventFields result;
	for (const auto& [name, value] : event) {
		if (spared.count(name) || isCounter(value)) {
			result.addField(std::string(name), std::string(value));
		} else if (!rarely()) {
			result.addField(std::string(name), rarely() ? strangeNumber() : std::string(value));
		}
	}
	return result;
}

TraceEventFields processEvent(const WorkerDetails& worker) {
	return eventWith(fieldsOf({ { "Type", "ProcessMetrics" },
	                            { "ZoneID", worker.interf.locality.zoneId().get().toString() },
	                            { "MachineID", worker.interf.locality.machineId().get().toString() } }),
	                 { "UptimeSeconds",    "Elapsed",
	                   "CPUSeconds",       "DiskIdleSeconds",
	                   "DiskReads",        "DiskWrites",
	                   "DiskReadsCount",   "DiskReadSectors",
	                   "DiskWritesCount",  "DiskWriteSectors",
	                   "DiskTotalBytes",   "DiskFreeBytes",
	                   "CurrentConnections", "ConnectionsEstablished",
	                   "ConnectionsClosed", "ConnectionErrors",
	                   "MbpsSent",         "MbpsReceived",
	                   "TLSPolicyFailures", "Memory",
	                   "ResidentMemory",   "UnusedAllocatedMemory" },
	                 moderate);
}

TraceEventFields hitEvent(TraceEventFields event) {
	return eventWith(event, { "CacheHits", "CacheMisses" }, amount);
}

TraceEventFields machineEvent(const WorkerDetails& worker) {
	return eventWith(
	    fieldsOf({ { "Type", "MachineMetrics" }, { "MachineID", worker.interf.locality.machineId().get().toString() } }),
	    { "TotalMemory", "CommittedMemory", "AvailableMemory", "CPUSeconds", "Elapsed", "MbpsSent", "MbpsReceived", "RetransSegs" },
	    moderate);
}

TraceEventFields startEvent() {
	return fieldsOf({ { "Type", "ProgramStart" },
	                  { "MemoryLimit", std::to_string(1 + chance().randomInt64(0, 1LL << 34)) },
	                  { "Version", "7.3.63" },
	                  { "CommandLine", strangeText() } });
}

TraceEventFields failureEvent() {
	TraceEventFields event = fieldsOf({ { "Time", format("%.6f", chance().random01() * 2e9) }, { "Type", "FileError" } });
	if (chance().coinflip()) {
		event.addField("Error", "io_error");
	}
	event.addField("Strange", strangeText());
	return event;
}

TraceEventFields latencyEvent() {
	return rarely() ? TraceEventFields()
	                : eventWith(fieldsOf({ { "Type", "Latency" } }),
	                            { "Count", "Min", "Max", "Median", "Mean", "P25", "P90", "P95", "P99", "P99.9" },
	                            moderate);
}

TraceEventFields bandEvent() {
	return rarely() ? TraceEventFields()
	                : eventWith(fieldsOf({ { "Type", "Bands" } }), { "Band0.01", "Band", "Band1", "Filtered", "Ban" }, counterText);
}

TraceEventFields busiestTag() {
	return rarely() ? TraceEventFields()
	                : eventWith(fieldsOf({ { "Type", "BusiestTag" },
	                                       { "TagCost", rarely() ? "0" : amount() },
	                                       { "TotalCost", std::to_string(chance().randomInt64(1, 1LL << 40)) },
	                                       { "Tag", strangeText() } }),
	                            { "FractionalBusyness", "Elapsed" },
	                            moderate);
}

TraceEventFields storageEvent() {
	TraceEventFields event = eventWith(fieldsOf({ { "Type", "StorageMetrics" } }),
	                                   { "BytesStored",      "KvstoreBytesUsed", "KvstoreBytesFree",
	                                     "KvstoreBytesAvailable", "KvstoreBytesTotal", "KvstoreSizeTotal",
	                                     "KvstoreNodeTotal", "KvstoreInlineKey", "QueryQueueMax",
	                                     "LocalRate",        "Version",          "DurableVersion",
	                                     "VersionLag" },
	                                   amount);
	return eventWith(event,
	                 { "BytesInput", "BytesDurable", "QueryQueue", "FinishedQueries", "LowPriorityQueries", "BytesQueried",
	                   "RowsQueried", "MutationBytes", "Mutations", "FetchedVersions", "FetchesFromLogs" },
	                 counterText);
}

TraceEventFields logEvent() {
	TraceEventFields event = eventWith(fieldsOf({ { "Type", "TLogMetrics" } }),
	                                   { "KvstoreBytesUsed", "KvstoreBytesFree", "KvstoreBytesAvailable", "KvstoreBytesTotal",
	                                     "QueueDiskBytesUsed", "QueueDiskBytesFree", "QueueDiskBytesAvailable",
	                                     "QueueDiskBytesTotal", "Version" },
	                                   amount);
	return eventWith(event, { "BytesInput", "BytesDurable" }, counterText);
}

TraceEventFields rocksEvent() {
	return chance().coinflip()
	           ? TraceEventFields()
	           : eventWith(fieldsOf({ { "Type", "RocksDBMetrics" } }),
	                       { "BlockCacheHits", "BlockCacheMisses", "EstPendCompactBytes", "AllMemtablesBytes",
	                         "EstimateSstReaderBytes", "BlockCacheUsage", "CommitDelayed", "StallMicros" },
	                       amount);
}

TraceEventFields ratekeeperEvent() {
	TraceEventFields event = fieldsOf({ { "Type", "RkUpdate" },
	                                    { "AutoThrottlingEnabled", chance().coinflip() ? "1" : "0" },
	                                    { "StorageServers", std::to_string(chance().randomInt(0, 3)) },
	                                    { "TLogs", std::to_string(chance().randomInt(0, 3)) },
	                                    { "Reason", std::to_string(chance().randomInt(0, 14)) },
	                                    { "ReasonServerID", "" } });
	event = eventWith(event, { "TPSLimit", "ReleasedTPS", "ReleasedBatchTPS" }, moderate);
	event = eventWith(event,
	                  { "TagsAutoThrottled", "TagsAutoThrottledBusyRead", "TagsAutoThrottledBusyWrite", "TagsManuallyThrottled" },
	                  []() { return std::to_string(chance().randomInt(0, 9)); });
	return eventWith(event,
	                 { "WorstFreeSpaceStorageServer", "WorstFreeSpaceTLog", "TotalDiskUsageBytes", "WorstStorageServerQueue",
	                   "LimitingStorageServerQueue", "WorstStorageServerVersionLag", "LimitingStorageServerVersionLag",
	                   "WorstStorageServerDurabilityLag", "LimitingStorageServerDurabilityLag", "WorstTLogQueue" },
	                 amount);
}

TraceEventFields grvTrafficEvent() {
	return eventWith(fieldsOf({ { "Type", "GrvProxyMetrics" } }),
	                 { "TxnStartOut", "TxnSystemPriorityStartOut", "TxnDefaultPriorityStartOut", "TxnBatchPriorityStartOut",
	                   "TxnRequestErrors" },
	                 counterText);
}

TraceEventFields commitTrafficEvent() {
	return eventWith(fieldsOf({ { "Type", "ProxyMetrics" }, { "NumTenants", amount() } }),
	                 { "Mutations", "MutationBytes", "TxnConflicts", "TxnRejectedForQueuedTooLong", "TxnCommitOutSuccess",
	                   "KeyServerLocationOut", "KeyServerLocationErrors", "TxnCommitErrors" },
	                 counterText);
}

TraceEventFields manifestEvent() {
	return eventWith(fieldsOf({ { "Type", "BlobManagerMetrics" } }),
	                 { "LastManifestDumpTs", "LastManifestSeqNo", "Epoch", "ManifestSizeInBytes" },
	                 amount);
}

TraceEventFields granuleWorkerEvent() {
	return eventWith(fieldsOf({ { "Type", "BlobWorkerMetrics" },
	                            { "ID", strangeText() },
	                            { "NumRangesAssigned", std::to_string(chance().randomInt(0, 90)) },
	                            { "MutationBytesBuffered", amount() } }),
	                 { "S3PutReqs", "S3GetReqs", "S3DeleteReqs", "CompressionBytesRaw", "CompressionBytesFinal" },
	                 counterText);
}

TraceEventFields recoveryEvent() {
	return eventWith(fieldsOf({ { "Type", "MasterRecoveryState" },
	                            { "StatusCode", std::to_string(chance().randomInt(0, 15)) },
	                            { "MissingIDs", strangeText() } }),
	                 { "RequiredTLogs", "RequiredCommitProxies", "RequiredGrvProxies", "RequiredResolvers" },
	                 []() { return std::to_string(chance().randomInt(0, 9)); });
}

NetworkAddress anyClientAddress() {
	if (chance().coinflip()) {
		return anyAddress();
	}
	IPAddress::IPAddressStore store{};
	store[chance().randomInt(0, 16)] = chance().randomInt(0, 256);
	return NetworkAddress(IPAddress(store), chance().randomInt(1, 4000), chance().coinflip(), chance().coinflip());
}

OpenDatabaseRequest::Samples anySamples() {
	OpenDatabaseRequest::Samples samples;
	samples.count = chance().randomInt(0, 100);
	for (int i = chance().randomInt(0, 5); i > 0; i--) {
		samples.samples.insert({ anyClientAddress(), Key(StringRef(strangeText())) });
	}
	return samples;
}

OpenDatabaseRequest anyRequest() {
	OpenDatabaseRequest request;
	request.clientCount = chance().randomInt(0, 1000);
	for (int i = chance().randomInt(0, 4); i > 0; i--) {
		Standalone<ClientVersionRef> version;
		version.clientVersion = StringRef(version.arena(), placeName("7.3.", 3));
		version.sourceVersion = StringRef(version.arena(), placeName("source", 3));
		version.protocolVersion = StringRef(version.arena(), placeName("protocol", 4));
		request.supportedVersions[version] = anySamples();
		request.maxProtocolSupported[placeName("protocol", 4)] = anySamples();
		request.issues[rarely() ? Key("incorrect_cluster_file_contents"_sr) : Key(StringRef(strangeText()))] = anySamples();
	}
	return request;
}

WorkerDetails anyResident() {
	WorkerDetails worker = anyWorker();
	LocalityData locality;
	locality.set(LocalityData::keyProcessId, Standalone<StringRef>(StringRef(strangeText())));
	locality.set(LocalityData::keyZoneId, Standalone<StringRef>(placeName("zone", 12)));
	locality.set(LocalityData::keyMachineId, Standalone<StringRef>(placeName("machine", 12)));
	if (!rarely()) {
		locality.set(LocalityData::keyDcId, Standalone<StringRef>(placeName("dc", 5)));
	}
	worker.interf.locality = locality;
	worker.degraded = rarely();
	return worker;
}

} // namespace

CrustaceanPopulation CrustaceanPopulation::sound() {
	CrustaceanPopulation people;
	people.workers = several(1, 20, anyResident);
	if (!rarely()) {
		people.configuration = anyConfiguration(people.workers);
	}
	if (chance().coinflip()) {
		people.healthyZone = placeName("zone", 12);
	}
	auto anyPlace = [&]() { return anyOf(people.workers).interf.address(); };
	for (const auto& worker : people.workers) {
		NetworkAddress address = worker.interf.address();
		people.processes[address] = rarely() ? TraceEventFields() : hitEvent(processEvent(worker));
		people.machines[address] = rarely() ? TraceEventFields() : machineEvent(worker);
		people.starts[address] = rarely() ? TraceEventFields() : startEvent();
		people.networks[address] = eventWith(fieldsOf({ { "Type", "NetworkMetrics" } }), { "Elapsed", "PriorityStarvedBelow1" }, moderate);
		people.failures[address] = rarely() ? failureEvent() : TraceEventFields();
		people.openErrors[address] =
		    rarely() ? fieldsOf({ { "Type", "TraceFileOpenError" }, { "Filename", strangeText() }, { "Error", "io_error" } })
		             : TraceEventFields();
		if (rarely()) {
			Standalone<VectorRef<StringRef>> issues;
			issues.push_back_deep(issues.arena(), StringRef(strangeText()));
			issues.push_back_deep(issues.arena(), "incorrect_cluster_file_contents"_sr);
			people.issues.emplace_back(address, issues);
		}
	}
	for (int i = chance().randomInt(0, 4); i > 0; i--) {
		CommitProxyInterface commitProxy;
		commitProxy.commit = decltype(commitProxy.commit)(Endpoint({ anyPlace() }, chance().randomUniqueID()));
		people.commitProxies.push_back({ commitProxy,
		                                 { { "CommitLatencyMetrics", latencyEvent() },
		                                   { "CommitLatencyBands", bandEvent() },
		                                   { "CommitBatchingWindowSize", latencyEvent() } } });
		GrvProxyInterface grvProxy;
		grvProxy.getConsistentReadVersion =
		    decltype(grvProxy.getConsistentReadVersion)(Endpoint({ anyPlace() }, chance().randomUniqueID()));
		people.grvProxies.push_back({ grvProxy,
		                              { { "GRVLatencyMetrics", latencyEvent() },
		                                { "GRVBatchLatencyMetrics", latencyEvent() },
		                                { "GRVLatencyBands", bandEvent() } } });
		TLogInterface log(chance().randomUniqueID(), chance().randomUniqueID(), LocalityData());
		log.peekMessages = decltype(log.peekMessages)(Endpoint({ anyPlace() }, chance().randomUniqueID()));
		people.logs.push_back({ log, { { "TLogMetrics", logEvent() } } });
	}
	for (int i = chance().randomInt(0, 8); i > 0; i--) {
		StorageServerInterface server(chance().randomUniqueID());
		server.getValue = decltype(server.getValue)(Endpoint({ anyPlace() }, chance().randomUniqueID()));
		if (rarely()) {
			server.tssPairID = chance().randomUniqueID();
		}
		Optional<StorageMetadataType> metadata;
		if (chance().coinflip()) {
			metadata = StorageMetadataType(
			    chance().randomInt(0, 2000000000), KeyValueStoreType::SSD_BTREE_V2, chance().coinflip());
		}
		people.storage.push_back({ StorageServerMetaInfo(server, metadata),
		                           { { "StorageMetrics", storageEvent() },
		                             { "ReadLatencyMetrics", latencyEvent() },
		                             { "ReadLatencyBands", bandEvent() },
		                             { "BusiestReadTag", busiestTag() },
		                             { "BusiestWriteTag", busiestTag() },
		                             { "RocksDBMetrics", rocksEvent() } } });
	}
	for (int i = chance().randomInt(0, 6); i > 0; i--) {
		double age = rarely() ? 3 * SERVER_KNOBS->COORDINATOR_REGISTER_INTERVAL : 0;
		people.clients[anyClientAddress()] = { now() - age, anyRequest() };
	}
	people.recovery = recoveryEvent();
	if (!rarely()) {
		people.available = fieldsOf({ { "Type", "MasterRecoveryAvailable" }, { "AvailableAtVersion", amount() } });
		people.generations =
		    fieldsOf({ { "Type", "MasterRecoveryGenerations" }, { "ActiveGenerations", std::to_string(chance().randomInt(0, 9)) } });
	}
	people.readVersion = rarely() ? ErrorOr<Version>(timed_out()) : ErrorOr<Version>(chance().randomInt64(0, 1LL << 40));
	people.ratekeeper = ratekeeperEvent();
	people.batchRatekeeper = ratekeeperEvent();
	people.grvTraffic = several(0, 4, grvTrafficEvent);
	people.commitTraffic = several(0, 4, commitTrafficEvent);
	people.granuleWorkers = several(0, 4, granuleWorkerEvent);
	people.manifest = manifestEvent();
	people.replicated = several(0, 4, []() { return rarely() ? Optional<int>() : Optional<int>(chance().randomInt(0, 5)); });
	return people;
}

CrustaceanPopulation CrustaceanPopulation::damaged() {
	CrustaceanPopulation people = sound();
	for (auto* events : { &people.processes, &people.machines, &people.networks, &people.openErrors }) {
		for (auto& [address, event] : *events) {
			event = damage(event);
		}
	}
	for (auto& [address, event] : people.starts) {
		event = damagedBeside(event, { "MemoryLimit" });
	}
	auto damageMetrics = [](auto& servers) {
		for (auto& [server, metrics] : servers) {
			for (auto& [name, event] : metrics) {
				event = damagedBeside(event, { "TotalCost" });
			}
		}
	};
	damageMetrics(people.commitProxies);
	damageMetrics(people.grvProxies);
	damageMetrics(people.logs);
	damageMetrics(people.storage);
	for (auto* event :
	     { &people.recovery, &people.available, &people.generations, &people.ratekeeper, &people.batchRatekeeper, &people.manifest }) {
		*event = damage(*event);
	}
	for (auto* events : { &people.grvTraffic, &people.commitTraffic, &people.granuleWorkers }) {
		for (auto& event : *events) {
			event = damage(event);
		}
	}
	return people;
}

CrustaceanStatusCase CrustaceanStatusCase::sound() {
	CrustaceanStatusCase question;
	question.dataEvents = soundDataEvents();
	question.copiesRemaining = -1;
	question.workers = several(0, 40, anyWorker);
	question.configuration = anyConfiguration(question.workers);
	question.scattered = question.workers;
	for (auto& worker : question.scattered) {
		if (rarely()) {
			worker.interf.locality.set(LocalityData::keyZoneId, Optional<Standalone<StringRef>>());
		}
	}
	question.coordinators.clientLeaderServers.resize(chance().randomInt(1, 10));
	question.coordinatorAddresses = several(1, 10, anyAddress);
	ServerDBInfo info;
	info.logSystemConfig = anyLogs();
	question.db = makeReference<AsyncVar<ServerDBInfo>>(info);
	for (const auto& worker : question.workers) {
		question.seats[worker.interf.address()] = worker.interf;
	}
	question.survivors = { chance().randomInt(-3, 8),
		                   chance().randomInt(-1, 7),
		                   anyOf<int>({ 100, -2, 0, 1, 2, 3 }),
		                   chance().randomInt(0, 3),
		                   chance().coinflip() };
	question.ratekeeper = fieldsOf({ { "Type", "RkUpdate" },
	                                 { "Reason", std::to_string(chance().randomInt(0, 14)) },
	                                 { "ReasonServerID", chance().coinflip() ? "" : chance().randomUniqueID().toString() } });
	question.limit = chance().random01() * 1000;
	question.released = question.limit * anyOf<double>({ 0.5, 0.8, 0.9, 2.0 });
	return question;
}

CrustaceanStatusCase CrustaceanStatusCase::damaged() {
	CrustaceanStatusCase question = sound();
	for (auto& event : question.dataEvents) {
		event = damage(event);
	}
	question.copiesRemaining = chance().randomInt(-1, 5);
	question.ratekeeper = damage(question.ratekeeper);
	question.limit = strangeReal();
	question.released = strangeReal();
	return question;
}

void crustaceanRehearse(const CrustaceanStatusTally& tally) {
	Rehearsal rehearsal(tally);
	int steps = chance().randomInt(1, 60);
	for (int i = 0; i < steps; i++) {
		rehearsal.play();
	}
	rehearsal.compare();
}

void crustaceanConform(const JsonBuilderObject& cluster) {
	JsonBuilderObject document;
	document["cluster"] = cluster;
	json_spirit::mValue schema, result;
	ASSERT(json_spirit::read_string(JSONSchemas::statusSchema.toString(), schema));
	ASSERT(json_spirit::read_string(document.getJson(), result));
	std::string mismatch;
	ASSERT(schemaMatch(schema, result, mismatch, SevError, true));
}
#endif
