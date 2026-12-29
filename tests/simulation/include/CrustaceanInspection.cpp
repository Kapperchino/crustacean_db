#include "CrustaceanInspection.h"
#include "CrustaceanLayers.h"
#include "CrustaceanStatusDocument.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/ReadYourWrites.h"

namespace {

struct CrustaceanMaybe {
	int32_t present;
	CrustaceanKey value;

	template <class T>
	Optional<T> read() const {
		return present ? Optional<T>(T(toRef(value))) : Optional<T>();
	}
};
struct CrustaceanRowView {
	CrustaceanKey key, value;
};
struct CrustaceanRowViews {
	const CrustaceanRowView* first;
	size_t count;
};
struct CrustaceanDemand {
	int32_t team, usableRegions;
};
struct CrustaceanPosture {
	int32_t replication, distribution;
	CrustaceanMaybe zone;
	int64_t seconds;
	CrustaceanMaybe unbalanced;
};

Optional<StorageWiggleMetrics> toWiggle(const CrustaceanMaybe& stored) {
	return stored.read<Value>().map(
	    [](const Value& value) { return ObjectReader::fromStringRef<StorageWiggleMetrics>(value, IncludeVersion()); });
}

void demand(const DatabaseConfiguration& configuration,
            CrustaceanDemand* demand,
            CrustaceanCollector<CrustaceanKey> datacenters) {
	*demand = { configuration.storageTeamSize, configuration.usableRegions };
	for (const auto& region : configuration.regions) {
		datacenters(toCrustacean(region.dcId));
	}
}

template <class Result, class Start, class... Arguments>
Future<Result> inspect(Start start, const Database& database, Arguments... arguments) {
	return CrustaceanActor<Result, CrustaceanInspected<Result>>::run([&](CrustaceanCompletion completion) {
		return start(toCrustacean(database), arguments..., completion);
	});
}

} // namespace

extern "C" {
uint64_t crustacean_inspect_version_epoch(DatabaseContext*, CrustaceanNotebook, CrustaceanCompletion);
uint64_t crustacean_inspect_consistency_check(DatabaseContext*, CrustaceanNotebook, CrustaceanCompletion);
uint64_t crustacean_inspect_streams(DatabaseContext*, CrustaceanNotebook, size_t rows, CrustaceanCompletion);
uint64_t crustacean_inspect_lock(DatabaseContext*, CrustaceanNotebook, CrustaceanCompletion);
uint64_t crustacean_inspect_primary_datacenter(DatabaseContext*, CrustaceanNotebook, size_t rows, CrustaceanCompletion);
uint64_t crustacean_inspect_previous_coordinators(DatabaseContext*, CrustaceanCompletion);
uint64_t crustacean_inspect_consistency_scan(DatabaseContext*, CrustaceanNotebook, CrustaceanCompletion);
uint64_t crustacean_inspect_wiggles(DatabaseContext*,
                                    CrustaceanKey primary,
                                    CrustaceanKey remote,
                                    int32_t first,
                                    CrustaceanCompletion);
uint64_t crustacean_inspect_latency(DatabaseContext*, CrustaceanNotebook, CrustaceanCompletion);
uint64_t crustacean_inspect_layers(DatabaseContext*, CrustaceanNotebook, CrustaceanCompletion);

void crustacean_inspection_note(JsonBuilderArray* messages, CrustaceanKey name, CrustaceanKey description) {
	messages->push_back(
	    JsonString::makeMessage(toRef(name).toString().c_str(), toRef(description).toString().c_str()));
}
void crustacean_inspection_lack(std::set<std::string>* reasons, CrustaceanKey reason) {
	reasons->insert(toRef(reason).toString());
}
const char* crustacean_inspection_explain(int32_t code) {
	return Error::fromCode(code).what();
}
JsonBuilderObject* crustacean_inspection_document(CrustaceanKey section) {
	return new JsonBuilderObject(CrustaceanFragment<JsonBuilderObject>(CrustaceanSection::read(toRef(section))));
}
Optional<Value>* crustacean_inspection_value(CrustaceanMaybe value) {
	return new Optional<Value>(value.read<Value>());
}
CrustaceanWiggleFigures* crustacean_inspection_wiggles(CrustaceanMaybe primary, CrustaceanMaybe remote) {
	return new CrustaceanWiggleFigures(toWiggle(primary), toWiggle(remote));
}
double crustacean_inspection_stopwatch() {
	return g_network->timer_monotonic();
}
void crustacean_inspection_adopt_version(CrustaceanBackupTransaction* from, CrustaceanBackupTransaction* to) {
	Transaction& source = toNative(from);
	Transaction& target = toNative(to);
	ASSERT(source.getReadVersion().isReady());
	target.setVersion(source.getReadVersion().get());
	target.getDatabase()->ssVersionVectorCache = source.getDatabase()->ssVersionVectorCache;
	target.trState->readVersionObtainedFromGrvProxy = source.trState->readVersionObtainedFromGrvProxy;
}
void crustacean_inspection_conflict(CrustaceanBackupTransaction* transaction) {
	toNative(transaction).makeSelfConflicting();
}
CrustaceanOutcome crustacean_inspection_limit(CrustaceanBackupTransaction* transaction, int64_t milliseconds) {
	return attempted([&] {
		toReadYourWrites(transaction)
		    ->setOption(FDBTransactionOptions::TIMEOUT, StringRef((uint8_t*)&milliseconds, sizeof(milliseconds)));
	});
}
uint64_t crustacean_inspection_horizon() {
	return JSONDoc::expires_reference_version;
}
void crustacean_inspection_set_horizon(int64_t version) {
	JSONDoc::expires_reference_version = uint64_t(version);
}
void crustacean_inspection_parse(CrustaceanKey text, CrustaceanCollector<CrustaceanKey> tree) {
	json_spirit::mValue document;
	json_spirit::read_string(toRef(text).toString(), document);
	if (document.type() == json_spirit::obj_type) {
		tree(toCrustacean(crustaceanWire(document.get_obj())));
	}
}
JsonBuilderObject* crustacean_inspection_present(CrustaceanKey tree, int32_t* length) {
	auto document = new JsonBuilderObject();
	document->addContents(crustaceanUnwire(toRef(tree)));
	*length = document->getFinalLength();
	return document;
}

CrustaceanLoadedSettings* crustacean_inspection_blueprint_open() {
	return new CrustaceanLoadedSettings();
}
void crustacean_inspection_blueprint_drop(CrustaceanLoadedSettings* blueprint) {
	delete blueprint;
}
void crustacean_inspection_blueprint_adopt(CrustaceanLoadedSettings* blueprint,
                                CrustaceanRowViews rows,
                                CrustaceanDemand* demanded,
                                CrustaceanCollector<CrustaceanKey> datacenters) {
	std::vector<KeyValueRef> settings;
	for (const auto* row = rows.first; row != rows.first + rows.count; row++) {
		settings.push_back(KeyValueRef(toRef(row->key), toRef(row->value)));
	}
	DatabaseConfiguration configuration;
	configuration.fromKeyValues(VectorRef<KeyValueRef>(settings.data(), int(settings.size())));
	blueprint->configuration = configuration;
	demand(configuration, demanded, datacenters);
}
void crustacean_inspection_blueprint_adopt_nothing(CrustaceanLoadedSettings* blueprint,
                                        CrustaceanDemand* demanded,
                                        CrustaceanCollector<CrustaceanKey> datacenters) {
	blueprint->configuration = DatabaseConfiguration();
	demand(blueprint->configuration.get(), demanded, datacenters);
}
void crustacean_inspection_blueprint_conclude(CrustaceanLoadedSettings* blueprint, CrustaceanPosture posture) {
	blueprint->concluded = true;
	blueprint->fullReplication = posture.replication;
	blueprint->distributionDisabled = posture.distribution;
	blueprint->healthyZone = posture.zone.read<Key>();
	blueprint->healthyZoneSeconds = posture.seconds;
	blueprint->rebalanceIgnored = posture.unbalanced.read<Value>();
}
}

Future<JsonBuilderObject> crustaceanVersionEpoch(const Database& database, CrustaceanNotebook notebook) {
	return inspect<JsonBuilderObject>(crustacean_inspect_version_epoch, database, notebook);
}
Future<Void> crustaceanConsistencyCheck(const Database& database, CrustaceanNotebook notebook) {
	return inspect<Void>(crustacean_inspect_consistency_check, database, notebook);
}
Future<Void> crustaceanSharedStreams(const Database& database, CrustaceanNotebook notebook) {
	return inspect<Void>(crustacean_inspect_streams, database, notebook, size_t(CLIENT_KNOBS->TOO_MANY));
}
Future<JsonBuilderObject> crustaceanLock(const Database& database, CrustaceanNotebook notebook) {
	return inspect<JsonBuilderObject>(crustacean_inspect_lock, database, notebook);
}
Future<Optional<Value>> crustaceanPrimaryDatacenter(const Database& database, CrustaceanNotebook notebook) {
	return inspect<Optional<Value>>(
	    crustacean_inspect_primary_datacenter, database, notebook, size_t(CLIENT_KNOBS->TOO_MANY));
}
Future<Optional<Value>> crustaceanPreviousCoordinators(const Database& database) {
	return inspect<Optional<Value>>(crustacean_inspect_previous_coordinators, database);
}
Future<Optional<Value>> crustaceanConsistencyScan(const Database& database) {
	return inspect<Optional<Value>>(crustacean_inspect_consistency_scan, database, CrustaceanNotebook());
}
Future<CrustaceanWiggleFigures> crustaceanReadWiggles(const Database& database, bool first) {
	const Key primary = perpetualStorageWiggleStatsPrefix.withSuffix("primary"_sr);
	const Key remote = perpetualStorageWiggleStatsPrefix.withSuffix("remote"_sr);
	return inspect<CrustaceanWiggleFigures>(
	    crustacean_inspect_wiggles, database, toCrustacean(primary), toCrustacean(remote), int32_t(first));
}
Future<JsonBuilderObject> crustaceanLatency(const Database& database, CrustaceanNotebook notebook) {
	return inspect<JsonBuilderObject>(crustacean_inspect_latency, database, notebook);
}
Future<JsonBuilderObject> crustaceanLayerStatus(const Database& database, CrustaceanNotebook notebook) {
	return inspect<JsonBuilderObject>(crustacean_inspect_layers, database, notebook);
}
