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

enum class CrustaceanLoaderChore : int32_t { Dispatch, RefreshUsage, ReportUsage };

struct CrustaceanRawLoader;

extern "C" {
CrustaceanRawLoader* crustacean_loader_new(CrustaceanBackupUid,
                                           DatabaseContext*,
                                           CrustaceanLoaderPeers*,
                                           CrustaceanLoaderKnobs);
void crustacean_loader_drop(CrustaceanRawLoader*);
uint64_t crustacean_loader_perform(CrustaceanRawLoader*, CrustaceanLoaderChore, CrustaceanCompletion);
uint64_t crustacean_loader_heartbeat(CrustaceanRawLoader*, CrustaceanReply, CrustaceanCompletion);
uint64_t crustacean_loader_initialize(CrustaceanRawLoader*, int32_t batch, CrustaceanReply, CrustaceanCompletion);
uint64_t crustacean_loader_finish_batch(CrustaceanRawLoader*, int32_t batch, CrustaceanReply, CrustaceanCompletion);
void crustacean_loader_configure(CrustaceanRawLoader*, CrustaceanItems<CrustaceanRangeVersion>, CrustaceanReply);
CrustaceanOutcome crustacean_loader_load(CrustaceanRawLoader*,
                                         int32_t batch,
                                         CrustaceanRestoreFile,
                                         CrustaceanOrigin*,
                                         CrustaceanReply);
void crustacean_loader_send(CrustaceanRawLoader*,
                            int32_t batch,
                            int32_t cargo,
                            CrustaceanItems<CrustaceanRoute>,
                            CrustaceanReply);
void crustacean_loader_finish(CrustaceanRawLoader*, int32_t terminates, CrustaceanReply);
}

struct RestoreBlock {
	std::string file;
	int64_t offset, length;
};

Future<Standalone<StringRef>> readRestoreBlock(Reference<IBackupContainer> const& container, RestoreBlock const& block);
Future<RangeResult> readRestoreRows(Reference<IBackupContainer> const& container,
                                    RestoreBlock const& block,
                                    Database const& database);
Future<Standalone<StringRef>> unsealMutation(Standalone<StringRef> const& header,
                                             Standalone<StringRef> const& sealed,
                                             Database const& database);

class CrustaceanLoader : public ReferenceCounted<CrustaceanLoader>, NonCopyable {
public:
	CrustaceanLoader(UID id, const Database& database, const RestoreControllerInterface& controller)
	  : identity(id), peers(makeReference<CrustaceanLoaderPeers>(database, controller)),
	    loader(crustacean_loader_new(toCrustacean(id), toCrustacean(database), peers.getPtr(), {})) {}
	~CrustaceanLoader() { crustacean_loader_drop(loader); }

	UID id() const { return identity; }

	Future<Void> perform(CrustaceanLoaderChore chore) {
		return run([=](auto completion) { return crustacean_loader_perform(loader, chore, completion); });
	}
	Future<Void> answerHeartbeat(const RestoreSimpleRequest& req) {
		return run([&](auto completion) {
			return crustacean_loader_heartbeat(loader, toCommonReply(req.reply, identity), completion);
		});
	}
	Future<Void> initialize(const RestoreVersionBatchRequest& req) {
		return run([&](auto completion) {
			return crustacean_loader_initialize(
			    loader, req.batchIndex, toCommonReply(req.reply, identity), completion);
		});
	}
	Future<Void> finishBatch(const RestoreVersionBatchRequest& req) {
		return run([&](auto completion) {
			return crustacean_loader_finish_batch(
			    loader, req.batchIndex, toCommonReply(req.reply, identity), completion);
		});
	}
	void configure(const RestoreSysInfoRequest& req);
	void load(const RestoreLoadFileRequest& req);
	void send(const RestoreSendMutationsToAppliersRequest& req);
	void finish(const RestoreFinishRequest& req) {
		crustacean_loader_finish(loader, req.terminate, toCommonReply(req.reply, identity));
	}

private:
	template <class Start>
	static Future<Void> run(Start start) {
		return CrustaceanActor<Void>::run(start);
	}

	const UID identity;
	const Reference<CrustaceanLoaderPeers> peers;
	CrustaceanRawLoader* const loader;
};
