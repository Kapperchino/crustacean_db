#pragma once
#include "CrustaceanRestore.h"
#include "fdbclient/BackupContainer.h"
#include "fdbclient/RestoreInterface.h"
#include "fdbserver/RestoreCommon.actor.h"

struct CrustaceanBackupFile {
	CrustaceanKey name;
	int64_t version, begin, end, blockBytes, bytes;
	int32_t index, partition, isRange;
};

struct CrustaceanInventoryView {
	CrustaceanItems<CrustaceanBackupFile> files;
	int64_t target;
	CrustaceanKey description;
};

struct CrustaceanInventory : ReferenceCounted<CrustaceanInventory>, NonCopyable {
	CrustaceanInventory(Version target, const std::string& description, const RestorableFileSet& found)
	  : target(target), description(description), files(found.ranges.begin(), found.ranges.end()) {
		files.insert(files.end(), found.logs.begin(), found.logs.end());
		for (const RestoreFileFR& file : files) {
			listed.push_back({ toCrustacean(StringRef(file.fileName)),
			                   file.version,
			                   file.beginVersion,
			                   file.endVersion,
			                   file.blockSize,
			                   file.fileSize,
			                   file.fileIndex,
			                   file.partitionId,
			                   file.isRange });
		}
	}

	CrustaceanInventoryView view() const { return { toCrustacean(listed), target, toCrustacean(StringRef(description)) }; }

private:
	const Version target;
	const std::string description;
	std::vector<RestoreFileFR> files;
	std::vector<CrustaceanBackupFile> listed;
};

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

	void open(const Key& requested, const Optional<std::string>& proxy) {
		if (url != requested || !container.isValid()) {
			TraceEvent("FastRestoreControllerInitBackupContainer")
			    .detail("URL", requested)
			    .detail("Proxy", proxy.present() ? proxy.get() : "");
			url = requested;
			container = IBackupContainer::openContainer(url.toString(), proxy, {});
		}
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

struct CrustaceanRawController;

extern "C" {
CrustaceanRawController* crustacean_controller_new(CrustaceanBackupUid,
                                                   DatabaseContext*,
                                                   CrustaceanFleet*,
                                                   CrustaceanItems<CrustaceanBackupUid> workers,
                                                   CrustaceanControllerKnobs);
void crustacean_controller_drop(CrustaceanRawController*);
uint64_t crustacean_controller_serve(CrustaceanRawController*, CrustaceanCompletion);
CrustaceanOutcome crustacean_controller_sample(CrustaceanRawController*,
                                               int32_t batch,
                                               CrustaceanBackupUid message,
                                               CrustaceanItems<CrustaceanSample>);
}

Future<Reference<CrustaceanInventory>> listRestoredFiles(Reference<IBackupContainer> const& container,
                                                         Database const& database,
                                                         RestoreRequest const& request);

class CrustaceanController : public ReferenceCounted<CrustaceanController>, NonCopyable {
public:
	CrustaceanController(const Database& database,
	                     const RestoreControllerInterface& controller,
	                     const std::map<UID, RestoreWorkerInterface>& workers);
	~CrustaceanController() { crustacean_controller_drop(controller); }

	UID id() const { return fleet->controller.id(); }

	Future<Void> serve() {
		return CrustaceanActor<Void>::run(
		    [this](auto completion) { return crustacean_controller_serve(controller, completion); });
	}
	void sample(const RestoreSamplesRequest& req);

private:
	const Reference<CrustaceanFleet> fleet;
	CrustaceanRawController* controller;
};
