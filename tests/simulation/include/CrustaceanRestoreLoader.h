#pragma once
#include "CrustaceanRestore.h"
#include "fdbclient/BackupContainer.h"

struct CrustaceanLoaderPeers : ReferenceCounted<CrustaceanLoaderPeers> {
	CrustaceanLoaderPeers(const Database& database, const RestoreControllerInterface& controller)
	  : database(database), controller(controller) {}

	void open(Key requested, Optional<std::string> proxy) {
		if (url != requested || !container.isValid()) {
			url = requested;
			container = IBackupContainer::openContainer(url.toString(), proxy, {});
		}
	}
	void meet(const RestoreSysInfo& sysInfo) {
		if (appliers.empty()) {
			appliers = sysInfo.appliers;
		}
	}

	const Database database;
	const RestoreControllerInterface controller;
	std::map<UID, RestoreApplierInterface> appliers;
	Reference<IBackupContainer> container;
	Key url;
};

struct CrustaceanOrigin {
	RestoreAsset asset;
	bool isRangeFile;
};

struct CrustaceanRestoreFile {
	CrustaceanRestoreAsset asset;
	CrustaceanKey url, proxy;
	int64_t blockBytes, version;
	int32_t source;
};

struct CrustaceanParcel {
	CrustaceanBackupUid applier;
	CrustaceanItems<CrustaceanDated> changes;
};

struct CrustaceanConsignment {
	int64_t index;
	CrustaceanItems<CrustaceanParcel> parcels;
	int32_t batch;
};

struct CrustaceanLoaderKnobs {
	CrustaceanRoleKnobs role;
	double messageBytes = SERVER_KNOBS->FASTRESTORE_LOADER_SEND_MUTATION_MSG_BYTES;
	int64_t sampleBytes = SERVER_KNOBS->FASTRESTORE_SAMPLE_MSG_BYTES;
	double scheduleSeconds = SERVER_KNOBS->FASTRESTORE_SCHED_UPDATE_DELAY;
	int64_t sendingBatches = SERVER_KNOBS->FASTRESTORE_SCHED_INFLIGHT_SEND_REQS;
	int64_t loadingFiles = SERVER_KNOBS->FASTRESTORE_SCHED_INFLIGHT_LOAD_REQS;
	int64_t sendingFiles = SERVER_KNOBS->FASTRESTORE_SCHED_INFLIGHT_SENDPARAM_THRESHOLD;
	int64_t futureSends = SERVER_KNOBS->FASTRESTORE_SCHED_SEND_FUTURE_VB_REQS_BATCH;
	int64_t loadsPerRound = SERVER_KNOBS->FASTRESTORE_SCHED_LOAD_REQ_BATCHSIZE;
	int32_t scrutinizes = SERVER_KNOBS->FASTRESTORE_EXPENSIVE_VALIDATION;
};

enum class CrustaceanLoaderTopic : int32_t { Heartbeat, Configure, Load, Send, Initialize, FinishBatch, Finish };

struct CrustaceanLoaderPage {
	CrustaceanLoaderTopic topic;
	int32_t batch, choice;
	CrustaceanReply reply;
	CrustaceanRestoreFile file;
	CrustaceanOrigin* origin;
	CrustaceanItems<CrustaceanRangeVersion> versions;
	CrustaceanItems<CrustaceanRoute> routes;
};

struct CrustaceanLoaderPost {
	const RestoreLoaderInterface loader;
	const Reference<CrustaceanLoaderPeers> peers;
};

class CrustaceanLoaderLetter : NonCopyable {
public:
	using Request = std::variant<RestoreSimpleRequest,
	                             RestoreSysInfoRequest,
	                             RestoreLoadFileRequest,
	                             RestoreSendMutationsToAppliersRequest,
	                             RestoreVersionBatchRequest,
	                             RestoreFinishRequest>;

	CrustaceanLoaderLetter(size_t place, Request request)
	  : topic(CrustaceanLoaderTopic(place)), request(std::move(request)) {}

	CrustaceanLoaderPage open(const CrustaceanLoaderPost& post);

private:
	const CrustaceanLoaderTopic topic;
	const Request request;
	std::vector<CrustaceanRangeVersion> versions;
	std::vector<CrustaceanRoute> routes;
};
