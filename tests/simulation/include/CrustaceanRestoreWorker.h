#pragma once
#include "CrustaceanRestoreController.h"
#include "CrustaceanRestoreLoader.h"

struct CrustaceanWorkerKnobs {
	int64_t failureSeconds = SERVER_KNOBS->FASTRESTORE_FAILURE_TIMEOUT;
	int64_t heartbeatSeconds = SERVER_KNOBS->FASTRESTORE_HEARTBEAT_INTERVAL;
	double sampledPercent = SERVER_KNOBS->FASTRESTORE_SAMPLING_PERCENT;
	int64_t loaders = SERVER_KNOBS->FASTRESTORE_NUM_LOADERS;
	int64_t appliers = SERVER_KNOBS->FASTRESTORE_NUM_APPLIERS;
	double transactionBytes = SERVER_KNOBS->FASTRESTORE_TXN_BATCH_MAX_BYTES;
	double batchBytes = SERVER_KNOBS->FASTRESTORE_VERSIONBATCH_MAX_BYTES;
	double electionSeconds = SERVER_KNOBS->FASTRESTORE_MONITOR_LEADER_DELAY;
	CrustaceanRequestKnobs requests;
};

struct CrustaceanBarracks : NonCopyable {
	explicit CrustaceanBarracks(const Database& database) : database(database) { mine.initEndpoints(); }

	const Database database;
	RestoreWorkerInterface leader, mine;
	CrustaceanRoster workers;
	Optional<RestoreControllerInterface> controller;
	Optional<RestoreLoaderInterface> loader;
	Optional<RestoreApplierInterface> applier;
};

Future<Void> crustaceanRestoreWorker(const Database& database);
