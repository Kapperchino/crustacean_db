#pragma once
#include <set>
#include "CrustaceanDatabase.h"
#include "fdbclient/DatabaseConfiguration.h"
#include "fdbclient/JsonBuilder.h"
#include "fdbclient/StorageWiggleMetrics.actor.h"

struct CrustaceanNotebook {
	JsonBuilderArray* messages = nullptr;
	std::set<std::string>* reasons = nullptr;
	bool* available = nullptr;
	int* regions = nullptr;
};

struct CrustaceanLoadedSettings {
	Optional<DatabaseConfiguration> configuration;
	bool concluded = false, fullReplication = false, distributionDisabled = false;
	Optional<Key> healthyZone;
	double healthyZoneSeconds = 0;
	Optional<Value> rebalanceIgnored;
};

using CrustaceanWiggleFigures = std::pair<Optional<StorageWiggleMetrics>, Optional<StorageWiggleMetrics>>;

template <class Result>
struct CrustaceanInspected {
	static Result decode(uint64_t value) {
		std::unique_ptr<Result> result(reinterpret_cast<Result*>(value));
		return std::move(*result);
	}
};

extern "C" {
uint64_t crustacean_inspect_configuration(DatabaseContext*,
                                          CrustaceanNotebook,
                                          size_t rows,
                                          int64_t versionsPerSecond,
                                          CrustaceanCompletion);
}

Future<JsonBuilderObject> crustaceanVersionEpoch(const Database&, CrustaceanNotebook);
Future<Void> crustaceanConsistencyCheck(const Database&, CrustaceanNotebook);
Future<Void> crustaceanSharedStreams(const Database&, CrustaceanNotebook);
Future<JsonBuilderObject> crustaceanLock(const Database&, CrustaceanNotebook);
Future<Optional<Value>> crustaceanPrimaryDatacenter(const Database&, CrustaceanNotebook);
Future<Optional<Value>> crustaceanConsistencyScan(const Database&);
Future<Optional<Value>> crustaceanPreviousCoordinators(const Database&);
Future<CrustaceanWiggleFigures> crustaceanReadWiggles(const Database&, bool first);
Future<JsonBuilderObject> crustaceanLatency(const Database&, CrustaceanNotebook);
Future<JsonBuilderObject> crustaceanLayerStatus(const Database&, CrustaceanNotebook);

template <class Result, class Decoder>
Future<Result> crustaceanLoadConfiguration(const Database& database, CrustaceanNotebook notebook, int rows) {
	return CrustaceanActor<Result, Decoder>::run([&](CrustaceanCompletion completion) {
		return crustacean_inspect_configuration(
		    toCrustacean(database), notebook, rows, CLIENT_KNOBS->CORE_VERSIONSPERSECOND, completion);
	});
}
