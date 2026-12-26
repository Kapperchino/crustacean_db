#include "CrustaceanConsole.h"
#include "CrustaceanManagement.h"
#include "fdbcli/FlowLineNoise.h"
#include "fdbcli/fdbcli.actor.h"
#include "fdbclient/Audit.h"
#include "fdbclient/BlobGranuleCommon.h"
#include "fdbclient/BuildFlags.h"
#include "fdbclient/ClusterConnectionFile.h"
#include "fdbclient/IKnobCollection.h"
#include "fdbclient/ManagementAPI.actor.h"
#include "fdbclient/MultiVersionTransaction.h"
#include "fdbclient/Status.h"
#include "fdbclient/StatusClient.h"
#include "fdbclient/TenantManagement.actor.h"
#include "fdbclient/versions.h"
#include "metacluster/Metacluster.h"
#include "flow/ApiVersion.h"
#include "fdbclient/ConsistencyScanInterface.actor.h"
#include "fdbclient/Schemas.h"
#include "flow/Hostname.h"
#include "flow/Platform.h"
#include "flow/SystemMonitor.h"
#include "flow/TLSConfig.actor.h"
#include "flow/ThreadHelper.actor.h"
#include "flow/genericactors.actor.h"
#include <signal.h>
#include "flow/actorcompiler.h"

#define API ((IClientApi*)MultiVersionApi::api)

extern const char* getSourceVersion();
extern TLSConfig tlsConfig;

using namespace fdb_cli;
using Choice = CrustaceanConsoleChoice;
using Tokens = std::vector<StringRef>;

struct CrustaceanConsoleOutfit {
	std::map<Choice, std::string> given;
	std::vector<std::pair<std::string, std::string>> knobs;

	bool has(Choice choice) const { return given.count(choice) > 0; }
	std::string text(Choice choice) const { return has(choice) ? given.at(choice) : std::string(); }
};

struct CrustaceanConsoleFeed {
	Reference<ChangeFeedData> data;
	Future<Void> reading;
};

struct CrustaceanConsole {
	Reference<ClusterConnectionFile> clusterFile;
	LineNoise& typist;
	bool isGiven;
	Database local;
	Reference<IDatabase> cluster, configuration;
	Reference<ITenant> tenant;
	Optional<TenantMapEntry> tenantEntry;
};

void fdb_cli::arrayGenerator(const char* text, const char* line, const char** options, std::vector<std::string>& found) {
	for (; *options; ++options) {
		if (!strncmp(*options, text, strlen(text))) {
			found.push_back(format("%s%s ", line, *options));
		}
	}
}

namespace {

class Alarm final : public SAV<Void>, public FastAllocated<Alarm> {
public:
	using FastAllocated<Alarm>::operator new;
	using FastAllocated<Alarm>::operator delete;

	explicit Alarm(CrustaceanConsoleAlarm* alarm) : SAV<Void>(1, 0), alarm(alarm) {}
	~Alarm() { crustacean_console_forget(alarm); }
	void cancel() override { crustacean_console_silence(alarm); }
	void destroy() override { delete this; }

private:
	CrustaceanConsoleAlarm* alarm;
};

struct Errand {
	Standalone<VectorRef<StringRef>> words;
	Reference<ITransaction> transaction;
	Future<Void> alarm;
	bool isOpen;

	explicit Errand(const CrustaceanConsoleErrand& errand)
	  : alarm(errand.alarm ? Future<Void>(new Alarm(errand.alarm)) : Future<Void>()),
	    isOpen(errand.isOpen) {
		if (errand.transaction) {
			transaction = toThreaded(errand.transaction);
		}
		for (size_t at = 0; at < errand.words.count; ++at) {
			words.push_back_deep(words.arena(), toRef(errand.words.first[at]));
		}
	}
	Tokens tokens() const { return Tokens(words.begin(), words.end()); }
};

using Command = Future<bool> (*)(CrustaceanConsole&, Errand&);

#define ON_CLUSTER(actor) [](CrustaceanConsole& at, Errand& errand) { return actor(at.cluster, errand.tokens()); }

const std::map<std::string, Command> commands = {
	{ "metacluster", ON_CLUSTER(metaclusterCommand) },
	{ "status",
	  [](CrustaceanConsole& at, Errand& errand) {
	      return statusCommandActor(at.cluster, at.local, errand.tokens(), at.isGiven);
	  } },
};

void say(CrustaceanKey text) {
	fwrite(toRef(text).begin(), 1, toRef(text).size(), stdout);
}
void complain(CrustaceanKey text) {
	fwrite(toRef(text).begin(), 1, toRef(text).size(), stderr);
}
void flush() {
	fflush(stdout);
}

CrustaceanBackupTransaction* begin(CrustaceanConsole* console, CrustaceanConsolePlace place) {
	switch (place) {
	case CrustaceanConsolePlace::Cluster:
		return toBackupTransaction(console->cluster->createTransaction());
	case CrustaceanConsolePlace::Configuration:
		return toBackupTransaction(console->configuration->createTransaction());
	case CrustaceanConsolePlace::Tenant:
		return toBackupTransaction(console->tenant->createTransaction());
	}
	UNREACHABLE();
}

CrustaceanOperation* enterTenant(CrustaceanConsole* console, CrustaceanKey text) {
	const TenantName name(toRef(text));
	return toOperation(guarded([&] {
		return map(TenantAPI::tryGetTenant(console->cluster, name),
		           [console, name](const Optional<TenantMapEntry>& entry) {
			           if (entry.present()) {
				           console->tenant = console->cluster->openTenant(name);
				           console->tenantEntry = entry;
			           }
			           return int(entry.present());
		           });
	}));
}
void leaveTenant(CrustaceanConsole* console) {
	console->tenant = Reference<ITenant>();
	console->tenantEntry = Optional<TenantMapEntry>();
}

CrustaceanOperation* readLine(CrustaceanConsole* console, CrustaceanKey prompt) {
	return toOperation(map(console->typist.read(toRef(prompt).toString()), [](const Optional<std::string>& line) {
		return line.present() ? Optional<Value>(Value(StringRef(line.get()))) : Optional<Value>();
	}));
}
void remember(CrustaceanConsole* console, CrustaceanKey line) {
	console->typist.historyAdd(toRef(line).toString());
}

CrustaceanOperation* interrupted() {
	return toOperation(LineNoise::onKeyboardInterrupt());
}
CrustaceanOperation* connected(CrustaceanConsole* console) {
	return toOperation(console->local->onConnected());
}

void showBriefly(const StatusObject& status) {
	printf("\n");
	printStatus(status, StatusClient::MINIMAL, true);
	printf("\n");
}

Void showFetched(const Optional<Value>& status) {
	if (status.present()) {
		json_spirit::mValue document;
		json_spirit::read_string(status.get().toString(), document);
		showBriefly(StatusObject(document.get_obj()));
	} else {
		fprintf(stderr, "ERROR: Failed to get status json from the cluster\n");
	}
	return Void();
}

Future<Void> fetchStatus(CrustaceanConsole* console) {
	Reference<ITransaction> transaction = console->cluster->createTransaction();
	if (!transaction->isValid()) {
		return map(StatusClient::statusFetcher(console->local), [](const StatusObject& status) {
			showBriefly(status);
			return Void();
		});
	}
	ThreadFuture<Optional<Value>> stored = transaction->get("\xff\xff/status/json"_sr);
	return holdWhile(transaction, holdWhile(stored, map(safeThreadFutureToFuture(stored), &showFetched)));
}

CrustaceanOperation* showStatus(CrustaceanConsole* console) {
	return toOperation(guarded([&] { return fetchStatus(console); }));
}

Standalone<StringRef>* letters(int32_t count) {
	return new Standalone<StringRef>(StringRef(deterministicRandom()->randomAlphaNumeric(count)));
}

CrustaceanOperation* reboot(CrustaceanConsole* console,
                            CrustaceanKey addresses,
                            CrustaceanConsoleExamination examination,
                            int32_t seconds) {
	const bool isThorough = examination == CrustaceanConsoleExamination::Thorough;
	return toOperation(guarded(
	    [&] { return safeThreadFutureToFuture(console->cluster->rebootWorker(toRef(addresses), isThorough, seconds)); }));
}
CrustaceanOperation* snapshot(CrustaceanConsole* console, CrustaceanKey id, CrustaceanKey command) {
	return toOperation(
	    guarded([&] { return safeThreadFutureToFuture(console->cluster->createSnapshot(toRef(id), toRef(command))); }));
}
CrustaceanOperation* recoverInto(CrustaceanConsole* console, CrustaceanKey datacenter) {
	return toOperation(guarded(
	    [&] { return safeThreadFutureToFuture(console->cluster->forceRecoveryWithDataLoss(toRef(datacenter))); }));
}
CrustaceanOperation* advance(CrustaceanConsole* console, int64_t version) {
	return toOperation(guarded([&] { return advanceVersion(console->local, version); }));
}
CrustaceanOperation* sampling(CrustaceanConsole* console) {
	Database database = console->local;
	return toOperation(guarded([&] {
		return map(database->globalConfig->onInitialized(), [database](const Void&) {
			const double rate = database->globalConfig->get<double>(fdbClientInfoTxnSampleRate,
			                                                        std::numeric_limits<double>::infinity());
			const int64_t size = database->globalConfig->get<int64_t>(fdbClientInfoTxnSizeLimit, -1);
			BinaryWriter writer(Unversioned());
			writer << rate << size;
			return writer.toValue();
		});
	}));
}

CrustaceanOutcome secondAddress(CrustaceanKey worker) {
	return attempted([&] {
		const auto interface = BinaryReader::fromStringRef<ClientWorkerInterface>(toRef(worker), IncludeVersion());
		return toKeptText(
		    interface.reboot.getEndpoint().addresses.secondaryAddress.map([](const NetworkAddress& address) -> Value {
			    return StringRef(address.toString());
		    }));
	});
}
CrustaceanOutcome partner(CrustaceanKey listing) {
	return attempted([&] {
		return toKeptText(decodeServerListValue(toRef(listing)).tssPairID.map([](const UID& id) {
			return BinaryWriter::toValue(id, Unversioned());
		}));
	});
}

CrustaceanOutcome storeAddress(CrustaceanKey listing) {
	return attempted(
	    [&] { return toKeptText(Value(StringRef(decodeServerListValue(toRef(listing)).address().toString()))); });
}
CrustaceanOutcome stableAddress(CrustaceanKey listing) {
	return attempted([&] {
		return toKeptText(Value(StringRef(decodeServerListValue(toRef(listing)).stableAddress().toString())));
	});
}
CrustaceanOperation* hotRanges(CrustaceanConsole* console, CrustaceanConsoleHeat heat) {
	return toOperation(guarded([&] {
		return map(console->local->getHotRangeMetrics(decodeServerListValue(toRef(heat.listing)),
		                                              KeyRangeRef(toRef(heat.begin), toRef(heat.end)),
		                                              static_cast<ReadHotSubRangeRequest::SplitType>(heat.measure),
		                                              heat.count),
		           [](const Standalone<VectorRef<ReadHotRangeWithMetrics>>& found) {
			           BinaryWriter writer(Unversioned());
			           writer << int32_t(found.size());
			           for (const auto& range : found) {
				           writer << range.keys.begin << range.keys.end << range.bytes << range.readBandwidthSec
				                  << range.readOpsSec;
			           }
			           return writer.toValue();
		           });
	}));
}

KeyRange rangeOf(CrustaceanKey begin, CrustaceanKey end) {
	return KeyRange(KeyRangeRef(toRef(begin), toRef(end)));
}
CrustaceanOutcome clusterKind(CrustaceanKey registration, int32_t* kind) {
	return attempted([&] {
		*kind = int32_t(
		    ObjectReader::fromStringRef<MetaclusterRegistrationEntry>(toRef(registration), IncludeVersion()).clusterType);
	});
}
std::map<Standalone<StringRef>, Optional<Value>> settingsOf(const CrustaceanConsoleTenancy& wanted) {
	std::map<Standalone<StringRef>, Optional<Value>> settings;
	for (size_t at = 0; at < wanted.settings.count; ++at) {
		const auto& setting = wanted.settings.first[at];
		settings[toRef(setting.name)] = setting.isSet ? Optional<Value>(toRef(setting.value)) : Optional<Value>();
	}
	return settings;
}
Future<Void> createdTenant(CrustaceanConsole* console, const CrustaceanConsoleTenancy& wanted) {
	const auto settings = settingsOf(wanted);
	metacluster::MetaclusterTenantMapEntry entry;
	for (const auto& [name, value] : settings) {
		entry.configure(name, value);
	}
	entry.tenantName = toRef(wanted.name);
	return metacluster::createTenant(console->cluster,
	                                 entry,
	                                 metacluster::AssignClusterAutomatically(settings.count("assigned_cluster"_sr) == 0));
}
CrustaceanOperation* orderTenant(CrustaceanConsole* console, CrustaceanConsoleTenancy wanted) {
	enum Deed { Create, Delete, DeleteById, Configure, Rename, Lock };
	return toOperation(guarded([&]() -> Future<Void> {
		const auto db = console->cluster;
		const TenantName name(toRef(wanted.name));
		switch (wanted.deed) {
		case Deed::Create:
			return createdTenant(console, wanted);
		case Deed::Delete:
			return metacluster::deleteTenant(db, name);
		case Deed::DeleteById:
			return metacluster::deleteTenant(db, wanted.tenant);
		case Deed::Configure:
			return metacluster::configureTenant(
			    db, name, settingsOf(wanted), metacluster::IgnoreCapacityLimit(wanted.detail != 0));
		case Deed::Rename:
			return metacluster::renameTenant(db, name, TenantName(toRef(wanted.replacement)));
		default:
			return metacluster::changeTenantLockState(db,
			                                          name,
			                                          static_cast<TenantAPI::TenantLockState>(wanted.detail),
			                                          UID(wanted.lock[0], wanted.lock[1]));
		}
	}));
}
template <class T>
Value namesOf(const std::vector<std::pair<Standalone<StringRef>, T>>& found) {
	BinaryWriter writer(Unversioned());
	writer << int32_t(found.size());
	for (const auto& [name, _] : found) {
		writer << StringRef(name);
	}
	return writer.toValue();
}
CrustaceanOperation* listTenants(CrustaceanConsole* console, CrustaceanConsoleListing wanted) {
	return toOperation(guarded([&]() -> Future<Value> {
		const TenantName begin(toRef(wanted.begin)), end(toRef(wanted.end));
		std::vector<metacluster::TenantState> stages;
		for (size_t at = 0; at < wanted.stages.count; ++at) {
			stages.push_back(static_cast<metacluster::TenantState>(wanted.stages.first[at]));
		}
		if (stages.empty()) {
			return map(metacluster::listTenants(console->cluster, begin, end, wanted.count, wanted.skipped),
			           &namesOf<int64_t>);
		}
		return map(metacluster::listTenantMetadata(
		               console->cluster, begin, end, wanted.count, wanted.skipped, stages),
		           &namesOf<metacluster::MetaclusterTenantMapEntry>);
	}));
}
bool isManagement(int32_t cluster) {
	return static_cast<ClusterType>(cluster) == ClusterType::METACLUSTER_MANAGEMENT;
}
template <class T>
Value described(const T& entry) {
	return Value(StringRef(entry.toJson()));
}
template <class T>
Optional<Value> documented(const Optional<T>& entry) {
	return entry.map([](const T& known) -> Value {
		return Value(StringRef(json_spirit::write_string(json_spirit::mValue(known.toJson()))));
	});
}
CrustaceanOperation* tenant(CrustaceanBackupTransaction* raw, CrustaceanConsoleTenant wanted) {
	return toOperation(guarded([&]() -> Future<Value> {
		const Reference<ITransaction> transaction = toThreaded(raw);
		if (!isManagement(wanted.cluster)) {
			return map(TenantAPI::getTenantTransaction(transaction, wanted.id), &described<TenantMapEntry>);
		}
		const auto found = wanted.isNamed
		                       ? metacluster::getTenantTransaction(transaction, TenantName(toRef(wanted.name)))
		                       : metacluster::getTenantTransaction(transaction, wanted.id);
		return map(found, &described<metacluster::MetaclusterTenantMapEntry>);
	}));
}
CrustaceanOperation* lockTenant(CrustaceanBackupTransaction* raw, CrustaceanConsoleTenancy wanted) {
	return toOperation(guarded([&] {
		const Reference<ITransaction> transaction = toThreaded(raw);
		return holdWhile(transaction,
		                 TenantAPI::changeLockState(transaction.getPtr(),
		                                            wanted.tenant,
		                                            static_cast<TenantAPI::TenantLockState>(wanted.detail),
		                                            UID(wanted.lock[0], wanted.lock[1])));
	}));
}
CrustaceanOperation* tenantGroups(CrustaceanBackupTransaction* raw, int32_t cluster, CrustaceanConsoleListing wanted) {
	return toOperation(guarded([&]() -> Future<Value> {
		const Reference<ITransaction> transaction = toThreaded(raw);
		const TenantGroupName begin(toRef(wanted.begin)), end(toRef(wanted.end));
		if (isManagement(cluster)) {
			return map(metacluster::listTenantGroupsTransaction(transaction, begin, end, wanted.count),
			           &namesOf<metacluster::MetaclusterTenantGroupEntry>);
		}
		return map(TenantAPI::listTenantGroupsTransaction(transaction, begin, end, wanted.count),
		           &namesOf<TenantGroupEntry>);
	}));
}
CrustaceanOperation* tenantGroup(CrustaceanBackupTransaction* raw, int32_t cluster, CrustaceanKey text) {
	return toOperation(guarded([&]() -> Future<Optional<Value>> {
		const Reference<ITransaction> transaction = toThreaded(raw);
		const TenantGroupName name(toRef(text));
		if (isManagement(cluster)) {
			return holdWhile(transaction,
			                 map(metacluster::tryGetTenantGroupTransaction(transaction, name),
			                     &documented<metacluster::MetaclusterTenantGroupEntry>));
		}
		return holdWhile(transaction,
		                 map(TenantAPI::tryGetTenantGroupTransaction(transaction, name), &documented<TenantGroupEntry>));
	}));
}
CrustaceanOutcome tenantPrefix(CrustaceanConsole* console) {
	return attempted([&] {
		return toKeptText(
		    console->tenantEntry.map([](const TenantMapEntry& entry) -> Value { return Value(StringRef(entry.prefix)); }));
	});
}
CrustaceanOperation* newestVersion(CrustaceanConsole* console) {
	return toOperation(guarded([&] {
		Transaction transaction(console->local);
		return transaction.getReadVersion();
	}));
}
CrustaceanOperation* orderBlobs(CrustaceanConsole* console, CrustaceanConsoleBlobs wanted) {
	enum Deed { Start, Stop, Flush, Compact, Restore };
	return toOperation(guarded([&] {
		const KeyRange range = rangeOf(wanted.begin, wanted.end);
		const Optional<Version> version = wanted.version ? Optional<Version>(*wanted.version) : Optional<Version>();
		const auto ordered = [&]() -> Future<bool> {
			switch (wanted.deed) {
			case Deed::Start:
				return console->local->blobbifyRange(range);
			case Deed::Stop:
				return console->local->unblobbifyRange(range);
			case Deed::Flush:
				return console->local->flushBlobRange(range, false, version);
			case Deed::Compact:
				return console->local->flushBlobRange(range, true, version);
			default:
				return console->local->blobRestore(normalKeys, version);
			}
		};
		return map(ordered(), [](const bool& done) { return int(done); });
	}));
}
CrustaceanOperation* purge(CrustaceanConsole* console, CrustaceanConsoleBlobs wanted) {
	return toOperation(guarded([&] {
		return console->local->purgeBlobGranules(
		    rangeOf(wanted.begin, wanted.end), *wanted.version, {}, wanted.deed != 0);
	}));
}
CrustaceanOperation* purged(CrustaceanConsole* console, CrustaceanKey purge) {
	return toOperation(guarded([&] { return console->local->waitPurgeGranulesComplete(Key(toRef(purge))); }));
}
CrustaceanOperation* verifyBlobs(CrustaceanConsole* console, CrustaceanConsoleBlobs wanted) {
	return toOperation(guarded([&] {
		return console->local->verifyBlobRange(rangeOf(wanted.begin, wanted.end),
		                                       wanted.version ? Optional<Version>(*wanted.version)
		                                                      : Optional<Version>());
	}));
}
CrustaceanOperation* granules(CrustaceanBackupTransaction* raw,
                              CrustaceanKey begin,
                              CrustaceanKey end,
                              int32_t count) {
	return toOperation(guarded([&] {
		const Reference<ITransaction> transaction = toThreaded(raw);
		ThreadFuture<Standalone<VectorRef<KeyRangeRef>>> asked =
		    transaction->getBlobGranuleRanges(KeyRangeRef(toRef(begin), toRef(end)), count);
		const auto found = safeThreadFutureToFuture(asked);
		return holdWhile(transaction, map(found, [](const Standalone<VectorRef<KeyRangeRef>>& ranges) -> Value {
			                 BinaryWriter writer(Unversioned());
			                 writer << int32_t(ranges.size());
			                 for (const auto& range : ranges) {
				                 writer << range.begin << range.end;
			                 }
			                 return writer.toValue();
		                 }));
	}));
}
CrustaceanOutcome granuleKey(CrustaceanKey begin, CrustaceanKey end, int64_t version) {
	return attempted([&] {
		return toKeptText(Optional<Value>(blobGranuleHistoryKeyFor(rangeOf(begin, end), version)));
	});
}
CrustaceanOutcome granule(CrustaceanKey key, CrustaceanKey stored) {
	return attempted([&] {
		const auto [range, version] = decodeBlobGranuleHistoryKey(toRef(key));
		const Standalone<BlobGranuleHistoryValue> value = decodeBlobGranuleHistoryValue(toRef(stored));
		BinaryWriter writer(Unversioned());
		writer << value.granuleID << range.begin << range.end << version << int32_t(value.parentVersions.size());
		for (const Version& parent : value.parentVersions) {
			writer << parent;
		}
		writer << int32_t(value.parentBoundaries.size());
		for (const KeyRef& boundary : value.parentBoundaries) {
			writer << boundary;
		}
		return toKeptText(Optional<Value>(writer.toValue()));
	});
}
CrustaceanOutcome feedRange(CrustaceanKey stored) {
	return attempted([&] {
		const KeyRange range = std::get<0>(decodeChangeFeedValue(toRef(stored)));
		BinaryWriter writer(Unversioned());
		writer << range.begin << range.end;
		return toKeptText(Optional<Value>(writer.toValue()));
	});
}
CrustaceanOperation* changeFeed(CrustaceanConsole* console,
                                CrustaceanKey id,
                                int32_t change,
                                CrustaceanKey begin,
                                CrustaceanKey end) {
	return toOperation(guarded([&] {
		return updateChangeFeed(
		    console->local, Key(toRef(id)), static_cast<ChangeFeedStatus>(change), rangeOf(begin, end));
	}));
}
CrustaceanOperation* popFeed(CrustaceanConsole* console, CrustaceanKey id, int64_t version) {
	return toOperation(guarded([&] { return console->local->popChangeFeedMutations(Key(toRef(id)), version); }));
}
CrustaceanConsoleFeed* followFeed(CrustaceanConsole* console, CrustaceanKey id, int64_t begin, int64_t end) {
	const auto data = makeReference<ChangeFeedData>();
	return new CrustaceanConsoleFeed{
		data, guarded([&] { return console->local->getChangeFeedStream(data, Key(toRef(id)), begin, end); })
	};
}
CrustaceanOperation* feedChanges(CrustaceanConsoleFeed* feed) {
	return toOperation(map(waitAndForward(feed->data->mutations.getFuture()),
	                       [](const Standalone<VectorRef<MutationsAndVersionRef>>& changes) -> Value {
		                       BinaryWriter writer(Unversioned());
		                       for (const auto& change : changes) {
			                       for (const auto& mutation : change.mutations) {
				                       const std::string line =
				                           fmt::format("{0} {1}\n", change.version, mutation.toString());
				                       writer.serializeBytes(StringRef(line));
			                       }
		                       }
		                       return writer.toValue();
	                       }));
}
CrustaceanOperation* feedReaches(CrustaceanConsoleFeed* feed, int64_t version) {
	return toOperation(guarded([&] { return feed->data->whenAtLeast(version); }));
}
void leaveFeed(CrustaceanConsoleFeed* feed) {
	delete feed;
}

CrustaceanOutcome storeId(CrustaceanKey listing) {
	return attempted([&] {
		return toKeptText(
		    Optional<Value>(BinaryWriter::toValue(decodeServerListValue(toRef(listing)).id(), Unversioned())));
	});
}
CrustaceanOperation* audit(CrustaceanConsole* console, CrustaceanConsoleAudit wanted) {
	return toOperation(guarded([&] {
		const auto type = static_cast<AuditType>(wanted.type);
		const UID cancelled(wanted.cancelled[0], wanted.cancelled[1]);
		const Future<UID> answered =
		    wanted.end.count == 0
		        ? cancelAuditStorage(console->clusterFile, type, cancelled, 60)
		        : auditStorage(console->clusterFile,
		                       KeyRange(KeyRangeRef(toRef(wanted.begin), toRef(wanted.end))),
		                       type,
		                       KeyValueStoreType(static_cast<KeyValueStoreType::StoreType>(wanted.engine)),
		                       60);
		return map(answered, [](const UID& id) { return BinaryWriter::toValue(id, Unversioned()); });
	}));
}
CrustaceanOutcome auditRecord(CrustaceanKey stored) {
	return attempted([&] {
		const AuditStorageState state = decodeAuditStorageState(toRef(stored));
		BinaryWriter writer(Unversioned());
		writer << state.id << state.range.begin << state.range.end << int32_t(state.type) << int32_t(state.phase)
		       << StringRef(state.error);
		return toKeptText(Optional<Value>(writer.toValue()));
	});
}

void writeStore(BinaryWriter& writer, const StorageServerInterface& store) {
	const std::string address = store.address().toString();
	const std::string locality = store.locality.toString();
	const Value listing = serverListValue(store);
	writer << StringRef(listing) << StringRef(address) << StringRef(locality);
}
void writeStores(BinaryWriter& writer, const std::vector<StorageServerInterface>& stores) {
	writer << int32_t(stores.size());
	for (const auto& store : stores) {
		writeStore(writer, store);
	}
}
Optional<Value> writtenShards(const ErrorOr<GetKeyServerLocationsReply>& reply) {
	if (!reply.present()) {
		return Optional<Value>();
	}
	BinaryWriter writer(Unversioned());
	writer << int32_t(reply.get().results.size());
	for (const auto& [range, stores] : reply.get().results) {
		writer << range.begin << range.end;
		writeStores(writer, stores);
	}
	return writer.toValue();
}
Optional<Value> writtenHolders(const KeyRangeLocationInfo& found) {
	if (!found.locations) {
		return Optional<Value>();
	}
	const auto locations = found.locations->locations();
	std::vector<StorageServerInterface> stores;
	for (int at = 0; locations && at < locations->size(); ++at) {
		stores.push_back(locations->getInterface(at));
	}
	BinaryWriter writer(Unversioned());
	writeStores(writer, stores);
	return writer.toValue();
}
Value writtenRows(const ErrorOr<GetKeyValuesReply>& reply) {
	if (reply.isError()) {
		throw reply.getError();
	}
	if (reply.get().error.present()) {
		throw reply.get().error.get();
	}
	BinaryWriter writer(Unversioned());
	writer << int32_t(reply.get().more) << int32_t(reply.get().data.size());
	for (const auto& row : reply.get().data) {
		writer << row.key << row.value;
	}
	return writer.toValue();
}
CrustaceanOperation* shards(CrustaceanConsole* console, CrustaceanKey begin, CrustaceanKey end) {
	return toOperation(guarded([&] {
		const auto ask = [db = console->local, wanted = KeyRange(KeyRangeRef(toRef(begin), toRef(end)))](
		                     const Reference<CommitProxyInfo>& proxies) {
			const auto replied =
			    proxies->get(0, &CommitProxyInterface::getKeyServersLocations)
			        .getReplyUnlessFailedFor(
			            GetKeyServerLocationsRequest(
			                {}, {}, wanted.begin, Optional<KeyRef>(wanted.end), 100, false, latestVersion, wanted.arena()),
			            2,
			            0);
			const Future<Optional<Value>> changed = map(db->onProxiesChanged(), [](const Void&) { return Optional<Value>(); });
			return chooseActor(map(replied, &writtenShards), changed);
		};
		return mapAsync(console->local->getCommitProxiesFuture(UseProvisionalProxies::False), ask);
	}));
}
CrustaceanOperation* holders(CrustaceanConsole* console, CrustaceanKey key, int64_t version) {
	return toOperation(guarded([&] {
		return map(getKeyLocation_internal(console->local,
		                                   {},
		                                   Key(toRef(key)),
		                                   SpanContext(),
		                                   Optional<UID>(),
		                                   UseProvisionalProxies::False,
		                                   Reverse::False,
		                                   version),
		           &writtenHolders);
	}));
}
CrustaceanOperation* held(CrustaceanConsoleHeld wanted) {
	return toOperation(guarded([&] {
		GetValueRequest request({}, {}, Key(toRef(wanted.begin)), wanted.version, {}, {}, {});
		return map(decodeServerListValue(toRef(wanted.listing)).getValue.getReply(request),
		           [](const GetValueReply& reply) { return reply.value; });
	}));
}
CrustaceanOperation* heldRows(CrustaceanConsoleHeld wanted) {
	return toOperation(guarded([&] {
		GetKeyValuesRequest request;
		request.begin = KeySelectorRef(request.arena, firstGreaterOrEqual(toRef(wanted.begin)));
		request.end = KeySelectorRef(request.arena, firstGreaterOrEqual(toRef(wanted.end)));
		request.limit = CLIENT_KNOBS->KRM_GET_RANGE_LIMIT;
		request.limitBytes = CLIENT_KNOBS->KRM_GET_RANGE_LIMIT_BYTES;
		request.version = wanted.version;
		request.tags = TagSet();
		return map(decodeServerListValue(toRef(wanted.listing)).getKeyValues.getReplyUnlessFailedFor(request, 2, 0),
		           &writtenRows);
	}));
}

ConsistencyScanInfo savedScan(CrustaceanKey stored) {
	return stored.count ? ObjectReader::fromStringRef<ConsistencyScanInfo>(toRef(stored), IncludeVersion())
	                     : ConsistencyScanInfo();
}
CrustaceanOutcome scanOf(CrustaceanKey stored, CrustaceanConsoleScan* found) {
	return attempted([&] {
		const ConsistencyScanInfo info = savedScan(stored);
		*found = { info.max_rate, info.target_interval, info.consistency_scan_enabled, info.restart };
	});
}
CrustaceanOutcome scanRecord(CrustaceanKey stored, CrustaceanConsoleScan scan) {
	return attempted([&] {
		ConsistencyScanInfo info = savedScan(stored);
		info.consistency_scan_enabled = scan.enabled;
		info.restart = scan.restart;
		info.max_rate = scan.ceiling;
		info.target_interval = scan.interval;
		return toKeptText(Value(ObjectWriter::toValue(info, IncludeVersion())));
	});
}
CrustaceanOutcome schema() {
	return attempted([] { return toKeptText(Value(JSONSchemas::clusterConfigurationSchema)); });
}
CrustaceanOutcome canonical(CrustaceanKey place) {
	return attempted([&] {
		const std::string text = toRef(place).toString();
		const bool isHostname = Hostname::isHostname(text);
		const std::string name =
		    isHostname ? Hostname::parse(text).toString() : NetworkAddress::parse(text).toString();
		return toKeptText(Value(StringRef(name)));
	});
}

CrustaceanOperation* perform(CrustaceanConsole* console, CrustaceanConsoleErrand raw) {
	Errand errand(raw);
	const std::string name = errand.words[0].toString();
	auto known = commands.find(name);
	if (known == commands.end()) {
		fprintf(stderr, "ERROR: Unknown command `%s'. Try `help'?\n", name.c_str());
		return toOperation(Future<int>(0));
	}
	return toOperation(guarded([&] {
		Future<int> performed = map(known->second(*console, errand), [](const bool& done) { return int(done); });
		return holdWhile(errand.words, performed);
	}));
}

int32_t showSavedStatus(CrustaceanKey path) {
	try {
		json_spirit::mValue value;
		json_spirit::read_string(readFileBytes(toRef(path).toString(), 10000000), value);
		printStatus(value.get_obj(), StatusClient::DETAILED, false, true);
		return 0;
	} catch (std::exception& error) {
		printf("Exception printing status: %s\n", error.what());
		return 1;
	} catch (Error& error) {
		printf("Error printing status: %d %s\n", error.code(), error.what());
		return 2;
	} catch (...) {
		printf("Unknown exception printing status.\n");
		return 3;
	}
}

CrustaceanConsoleSettings* receive(int argc, char* argv[], int32_t* status) {
	std::vector<CrustaceanKey> words;
	for (int at = 0; at < argc; ++at) {
		words.push_back(toCrustacean(StringRef(reinterpret_cast<const uint8_t*>(argv[at]), strlen(argv[at]))));
	}
	const std::string build = jsonBuildInformation(), clusterFile = platform::getDefaultClusterFilePath();
	const std::string source = getSourceVersion(), package = FDB_VT_PACKAGE_NAME, version = FDB_VT_VERSION;
	return crustacean_console_receive(words,
	                                  { toCrustacean(StringRef(package)),
	                                    toCrustacean(StringRef(version)),
	                                    toCrustacean(StringRef(source)),
	                                    toCrustacean(StringRef(build)),
	                                    toCrustacean(StringRef(clusterFile)),
	                                    currentProtocolVersion().version() },
	                                  &showSavedStatus,
	                                  &say,
	                                  &complain,
	                                  status);
}

void equip(CrustaceanConsoleOutfit* outfit, Choice choice, CrustaceanKey name, CrustaceanKey text) {
	if (choice == Choice::Knob) {
		outfit->knobs.emplace_back(toRef(name).toString(), toRef(text).toString());
	} else {
		outfit->given[choice] = toRef(text).toString();
	}
}

void chooseTraces(const CrustaceanConsoleOutfit& outfit) {
	if (!outfit.has(Choice::Trace)) {
		return;
	}
	const std::string directory = outfit.text(Choice::TraceDirectory);
	const std::string traceFormat = outfit.text(Choice::TraceFormat), group = outfit.text(Choice::TraceGroup);
	if (directory.empty()) {
		setNetworkOption(FDBNetworkOptions::TRACE_ENABLE);
	} else {
		setNetworkOption(FDBNetworkOptions::TRACE_ENABLE, StringRef(directory));
	}
	if (!traceFormat.empty()) {
		setNetworkOption(FDBNetworkOptions::TRACE_FORMAT, StringRef(traceFormat));
	}
	setNetworkOption(FDBNetworkOptions::ENABLE_SLOW_TASK_PROFILING);
	if (!group.empty()) {
		setNetworkOption(FDBNetworkOptions::TRACE_LOG_GROUP, StringRef(group));
	}
}

struct Secret {
	Choice choice;
	FDBNetworkOptions::Option option;
	const char* title;
};

void chooseSecurity(const CrustaceanConsoleOutfit& outfit, const Secret& secret) {
	const std::string text = outfit.text(secret.choice), password = outfit.text(Choice::TlsPassword);
	if (text.empty()) {
		return;
	}
	if (secret.choice == Choice::TlsKey && !password.empty()) {
		setNetworkOption(FDBNetworkOptions::TLS_PASSWORD, StringRef(password));
	}
	setNetworkOption(secret.option, StringRef(text));
}

bool secure(const CrustaceanConsoleOutfit& outfit) {
	const Secret secrets[] = {
		{ Choice::TlsCertificates, FDBNetworkOptions::TLS_CERT_PATH, "certificate path" },
		{ Choice::TlsAuthorities, FDBNetworkOptions::TLS_CA_PATH, "CA path" },
		{ Choice::TlsKey, FDBNetworkOptions::TLS_KEY_PATH, "key path" },
		{ Choice::TlsPeers, FDBNetworkOptions::TLS_VERIFY_PEERS, "peer verification" },
	};
	return std::all_of(std::begin(secrets), std::end(secrets), [&](const Secret& secret) {
		try {
			chooseSecurity(outfit, secret);
			return true;
		} catch (Error& error) {
			const std::string text = outfit.text(secret.choice);
			fprintf(stderr, "ERROR: cannot set TLS %s to `%s' (%s)\n", secret.title, text.c_str(), error.what());
			return false;
		}
	});
}

int describeSecurity() {
	printf("TLS Configuration:\n");
	printf("\tCertificate Path: %s\n", tlsConfig.getCertificatePathSync().c_str());
	printf("\tKey Path: %s\n", tlsConfig.getKeyPathSync().c_str());
	printf("\tCA Path: %s\n", tlsConfig.getCAPathSync().c_str());
	try {
		LoadedTLSConfig loaded = tlsConfig.loadSync();
		printf("\tPassword: %s\n", loaded.getPassword().empty() ? "Not configured" : "Exists, but redacted");
		printf("\n");
		loaded.print(stdout);
		return 0;
	} catch (Error& error) {
		fprintf(stderr, "ERROR: %s (%d)\n", error.what(), error.code());
		printf("Use --log and look at the trace logs for more detailed information on the failure.\n");
		return 1;
	}
}

bool isSecuredAsNeeded(const ClusterConnectionString& connection) {
	const LoadedTLSConfig loaded = tlsConfig.loadSync();
	const bool isSecured =
	    !loaded.getCertificateBytes().empty() || !loaded.getKeyBytes().empty() || !loaded.getCABytes().empty();
	const auto& coordinators = connection.coords;
	const auto& names = connection.hostnames;
	return isSecured ||
	       !std::all_of(coordinators.begin(), coordinators.end(), [](const auto& at) { return at.isTLS(); }) ||
	       !std::all_of(names.begin(), names.end(), [](const auto& at) { return at.isTLS; });
}

std::string toLine(int argc, char* argv[]) {
	std::string line;
	for (int at = 0; at < argc; ++at) {
		line += (at ? " " : "") + std::string(argv[at]);
	}
	return line;
}

bool open(CrustaceanConsole& console, const CrustaceanConsoleOutfit& outfit, int apiVersion) {
	const std::string path = outfit.text(Choice::ClusterFile), location = console.clusterFile->getLocation();
	TraceEvent::setNetworkThread();
	try {
		console.local = Database::createDatabase(console.clusterFile, apiVersion, IsInternal::False);
		if (!console.isGiven) {
			printf("Using cluster file `%s'.\n", location.c_str());
		}
		console.cluster = API->createDatabase(path.c_str());
		console.configuration = API->createDatabase(path.c_str());
		console.configuration->setOption(FDBDatabaseOptions::USE_CONFIG_DATABASE);
		return true;
	} catch (Error& error) {
		fprintf(stderr, "ERROR: %s (%d)\n", error.what(), error.code());
		printf("Unable to connect to cluster from `%s'\n", location.c_str());
		return false;
	}
}

void traceStart(const CrustaceanConsole& console, const std::string& commandLine) {
	TraceEvent("CLIProgramStart")
	    .setMaxEventLength(12000)
	    .detail("SourceVersion", getSourceVersion())
	    .detail("Version", FDB_VT_VERSION)
	    .detail("PackageName", FDB_VT_PACKAGE_NAME)
	    .detailf("ActualTime", "%lld", DEBUG_DETERMINISM ? 0 : time(nullptr))
	    .detail("ClusterFile", console.clusterFile->toString())
	    .detail("ConnectionString", console.clusterFile->getConnectionString().toString())
	    .setMaxFieldLength(10000)
	    .detail("CommandLine", commandLine)
	    .trackLatest("ProgramStart");
}

void complete(const std::string& text, std::vector<std::string>& found) {
	crustacean_console_complete(toCrustacean(StringRef(text)), &found, [](void* list, CrustaceanKey completion) {
		static_cast<std::vector<std::string>*>(list)->push_back(toRef(completion).toString());
	});
}

LineNoise::Hint hint(const std::string& text) {
	LineNoise::Hint hint;
	crustacean_console_hint(toCrustacean(StringRef(text)), &hint, [](void* hint, CrustaceanKey shown) {
		*static_cast<LineNoise::Hint*>(hint) = LineNoise::Hint(toRef(shown).toString(), 90, false);
	});
	return hint;
}

template <class Use>
void withHistory(const char* failure, const std::string& path, Use use) {
	try {
		use();
	} catch (Error& error) {
		TraceEvent(SevWarnAlways, failure).error(error).detail("Filename", path).GetLastError();
	}
}

Void announceExpiry(const Void&) {
	fprintf(stderr, "Specified timeout reached -- exiting...\n");
	return Void();
}

Future<Void> stopAfter(Future<int> performed, int seconds) {
	Future<Void> expired = seconds ? map(delay(seconds), &announceExpiry) : Future<Void>(Never());
	return map(errorOr(success(performed) || expired), [](const ErrorOr<Void>&) {
		API->stopNetwork();
		return Void();
	});
}

int converse(CrustaceanConsoleSettings* settings,
             const CrustaceanConsoleOutfit& outfit,
             Reference<ClusterConnectionFile> clusterFile,
             const std::string& commandLine) {
	const CrustaceanConsoleLimits limits = crustacean_console_limits(settings);
	API->selectApiVersion(limits.apiVersion);
	if (outfit.has(Choice::FutureProtocol)) {
		API->useFutureProtocolVersion();
	}
	API->setupNetwork();
	IKnobCollection::setupKnobs(outfit.knobs);
	IKnobCollection::getMutableGlobalKnobCollection().initialize(Randomize::False, IsSimulated::False);
	Future<Void> memoryUsageMonitor = startMemoryUsageMonitor(limits.memory);

	const bool isHinting = !outfit.has(Choice::WithoutHints);
	LineNoise typist(
	    &complete,
	    [isHinting](const std::string& text) { return isHinting ? hint(text) : LineNoise::Hint(); },
	    1000,
	    false);
	std::string history;
	withHistory("ErrorLoadingCliHistory", "<unknown>", [&] {
		history = joinPath(getUserHomeDirectory(), ".fdbcli_history");
		withHistory("ErrorLoadingCliHistory", history, [&] { typist.historyLoad(history); });
	});

	CrustaceanConsole console{ clusterFile, typist, outfit.has(Choice::Commands) };
	Future<int> performed = 1;
	if (open(console, outfit, limits.apiVersion)) {
		if (outfit.has(Choice::Trace)) {
			traceStart(console, commandLine);
		}
		const CrustaceanConsoleDesk desk = { &console,     &say,         &complain,  &flush,    &begin,
			                                 &enterTenant, &leaveTenant, &readLine,  &remember, &interrupted,
			                                 &connected,   &showStatus,  &letters,   &reboot,   &snapshot,
			                                 &recoverInto, &advance,     &sampling,  &secondAddress,
			                                 &partner,     &canonical,   &schema, &storeAddress, &stableAddress, &hotRanges,
			                                 &clusterKind, &orderTenant, &listTenants, &tenant, &lockTenant,
			                                 &tenantGroups, &tenantGroup, &tenantPrefix, &newestVersion, &orderBlobs, &purge, &purged, &verifyBlobs,
			                                 &granules, &granuleKey, &granule, &feedRange, &changeFeed, &popFeed,
			                                 &followFeed, &feedChanges, &feedReaches, &leaveFeed, &storeId,
			                                 &audit,       &auditRecord, &shards,
			                                 &holders,     &held,        &heldRows, &scanOf,
			                                 &scanRecord,  &perform };
		performed = CrustaceanActor<int>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_console_run(settings, desk, completion); });
	}
	performed = map(performed, [&](const int& status) {
		if (!history.empty()) {
			withHistory("ErrorSavingCliHistory", history, [&] { typist.historySave(history); });
		}
		return status;
	});
	Future<Void> stopped = stopAfter(performed, limits.timeout);
	API->runNetwork();
	return performed.isReady() ? performed.get() : 1;
}

} // namespace

int main(int argc, char** argv) {
	platformInit();
	Error::init();
	std::set_new_handler(&platform::outOfMemory);
	registerCrashHandler();

	struct sigaction act;
	sigemptyset(&act.sa_mask);
	act.sa_flags = 0;
	act.sa_handler = SIG_IGN;
	sigaction(SIGINT, &act, nullptr);

	const std::string commandLine = toLine(argc, argv);
	int32_t status = 0;
	CrustaceanConsoleSettings* settings = receive(argc, argv, &status);
	if (!settings) {
		return status;
	}
	CrustaceanConsoleOutfit outfit;
	crustacean_console_equip(settings, &outfit, &equip);
	chooseTraces(outfit);
	if (!secure(outfit)) {
		return 1;
	}
	try {
		setNetworkOption(FDBNetworkOptions::DISABLE_CLIENT_STATISTICS_LOGGING);
	} catch (Error& error) {
		fprintf(stderr, "ERROR: cannot disable logging client related information (%s)\n", error.what());
		return 1;
	}
	if (outfit.has(Choice::DescribeSecurity)) {
		return describeSecurity();
	}

	const auto resolved = ClusterConnectionFile::lookupClusterFileName(outfit.text(Choice::ClusterFile));
	Reference<ClusterConnectionFile> clusterFile;
	try {
		clusterFile = makeReference<ClusterConnectionFile>(resolved.first);
	} catch (Error& error) {
		if (error.code() == error_code_operation_cancelled) {
			throw;
		}
		fprintf(stderr, "%s\n", ClusterConnectionFile::getErrorString(resolved, error).c_str());
		return 1;
	}
	if (!isSecuredAsNeeded(clusterFile->getConnectionString())) {
		fprintf(stderr,
		        "ERROR: fdbcli is not configured with TLS, but all of the coordinators have TLS addresses.\n");
		return 1;
	}
	try {
		return converse(settings, outfit, clusterFile, commandLine);
	} catch (Error& error) {
		fprintf(stderr, "ERROR: %s (%d)\n", error.what(), error.code());
		return 1;
	}
}
