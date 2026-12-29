#pragma once
#include "CrustaceanRestore.h"
#include "fdbclient/BackupContainerFileSystem.h"
#include "fdbclient/RestoreInterface.h"

struct CrustaceanOrder {
	explicit CrustaceanOrder(const RestoreRequest& request) : request(request), description(request.toString()) {}

	const RestoreRequest request;
	const std::string description;
};

struct CrustaceanFleet : ReferenceCounted<CrustaceanFleet>, NonCopyable {
	CrustaceanFleet(const Database& database,
	                const RestoreControllerInterface& controller,
	                const std::map<UID, RestoreWorkerInterface>& workers)
	  : database(database), controller(controller), workers(workers) {}

	BackupContainerFileSystem* open(const Key& requested, const Optional<std::string>& proxy) {
		if (url != requested || !container.isValid()) {
			TraceEvent("FastRestoreControllerInitBackupContainer")
			    .detail("URL", requested)
			    .detail("Proxy", proxy.present() ? proxy.get() : "");
			url = requested;
			container = IBackupContainer::openContainer(url.toString(), proxy, {});
		}
		container->addref();
		return static_cast<BackupContainerFileSystem*>(container.getPtr());
	}

	const Database database;
	const RestoreControllerInterface controller;
	const std::map<UID, RestoreWorkerInterface> workers;
	std::map<UID, RestoreLoaderInterface> loaders;
	std::map<UID, RestoreApplierInterface> appliers;
	Reference<IBackupContainer> container;
	Key url;
};

struct CrustaceanControllerKnobs {
	CrustaceanRoleKnobs role;
	double batchBytes = SERVER_KNOBS->FASTRESTORE_VERSIONBATCH_MAX_BYTES;
	double launchSeconds = SERVER_KNOBS->FASTRESTORE_VB_LAUNCH_DELAY;
	double monitorSeconds = SERVER_KNOBS->FASTRESTORE_VB_MONITOR_DELAY;
	double livenessSeconds = SERVER_KNOBS->FASTRESTORE_HEARTBEAT_MAX_DELAY;
	double rateSeconds = SERVER_KNOBS->FASTRESTORE_RATE_UPDATE_SECONDS;
	double writeMegabytes = SERVER_KNOBS->FASTRESTORE_WRITE_BW_MB;
	int64_t appliers = SERVER_KNOBS->FASTRESTORE_NUM_APPLIERS;
	int64_t loaders = SERVER_KNOBS->FASTRESTORE_NUM_LOADERS;
	int32_t rowLimit = CLIENT_KNOBS->TOO_MANY;
	int32_t readsRangeVersions = SERVER_KNOBS->FASTRESTORE_GET_RANGE_VERSIONS_EXPENSIVE;
	int32_t usesRangeFiles = SERVER_KNOBS->FASTRESTORE_USE_RANGE_FILE;
	int32_t usesLogFiles = SERVER_KNOBS->FASTRESTORE_USE_LOG_FILE;
	int32_t dumpsInsertions = SERVER_KNOBS->FASTRESTORE_DUMP_INSERT_RANGE_VERSION;
};

enum class CrustaceanTitle : int32_t { Loader, Applier, Controller };

struct CrustaceanSamplesPage {
	int32_t batch;
	CrustaceanBackupUid message;
	CrustaceanItems<CrustaceanSample> samples;
	CrustaceanReply reply;
};

class CrustaceanSamplesLetter : NonCopyable {
public:
	explicit CrustaceanSamplesLetter(const RestoreSamplesRequest& request) : request(request) {}

	CrustaceanSamplesPage open() {
		for (const SampledMutation& sampled : request.samples) {
			samples.push_back({ toCrustacean(sampled.key), sampled.size });
		}
		return { request.batchIndex, toCrustacean(request.id), toCrustacean(samples), toCommonReply(request.reply, request.id) };
	}

private:
	const RestoreSamplesRequest request;
	std::vector<CrustaceanSample> samples;
};
