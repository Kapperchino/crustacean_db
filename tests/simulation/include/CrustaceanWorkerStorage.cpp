#include "CrustaceanWorkerStorage.h"
#include "CrustaceanItems.h"
#include "CrustaceanWorkerRoles.h"
#include "CrustaceanWorkerText.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbrpc/LoadBalance.actor.h"
#include "fdbserver/Knobs.h"
#include "flow/CodeProbe.h"
#include "flow/Platform.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

struct CrustaceanWorkerTenant {
	UID id;
	CrustaceanKey file;
	uint32_t engine;
	int32_t remoteStores;
	double rebootDelay;
};
struct CrustaceanWorkerNeighbor {
	UID id;
	uint32_t engine;
};
struct CrustaceanWorkerSeed {
	int32_t locality;
	uint32_t id;
};
struct CrustaceanWorkerConsideration {
	void* notice;
	CrustaceanWorkerRecruitment recruitment;
};

namespace {

uint32_t storageEngineOf(KeyValueStoreType type) {
	return uint32_t(type.storeType());
}

} // namespace

class CrustaceanWorkerPremises : NonCopyable {
public:
	explicit CrustaceanWorkerPremises(CrustaceanWorkerLease lease) : lease(lease) {}

	std::string fileName() const { return basename(lease.filename); }
	void moveIn() { lease.runningStorages->emplace(lease.id, lease.storeType); }
	void moveOut() { lease.runningStorages->erase(std::make_pair(lease.id, lease.storeType)); }

	size_t enlistCleaner() {
		const bool added =
		    lease.storageCleaners
		        ->insert({ lease.id, { lease.storeType, lease.locality, lease.filename, Future<Void>(Void()) } })
		        .second;
		return added ? lease.storageCleaners->size() : 0;
	}

	void expectReopening() { lease.filesClosed->add(lease.rebootKVStore->getFuture()); }

	void reopen(bool ownProcess) {
		lease.store = openKVStore(lease.storeType,
		                          lease.filename,
		                          lease.id,
		                          lease.memoryLimit,
		                          false,
		                          lease.validateDataFiles,
		                          ownProcess,
		                          lease.db);
		Promise<Void> nextReboot;
		lease.filesClosed->add(lease.store->onClosed() || nextReboot.getFuture());
		lease.rebootKVStore->send(Void());
		lease.rebootKVStore->swap(nextReboot);
	}

	CrustaceanOperation* restart() {
		StorageServerInterface recruited;
		recruited.uniqueID = lease.id;
		recruited.locality = lease.locality;
		recruited.tssPairID = lease.isTss ? Optional<UID>(UID()) : Optional<UID>();
		recruited.initEndpoints();
		crustaceanWorkerDumpTokens(recruited);
		Future<Void> server = storageServer(
		    lease.store, recruited, lease.db, lease.folder, Promise<Void>(), Reference<IClusterConnectionRecord>());
		Future<Void> closed = lease.store->onClosed();
		return toOperation(crustaceanWorkerSupervise(
		    server, server.isReady() ? Never() : lease.store->getError(), closed, lease.id));
	}

private:
	CrustaceanWorkerLease lease;
};

class CrustaceanWorkerRemains : NonCopyable {
public:
	CrustaceanWorkerRemains(Reference<AsyncVar<ServerDBInfo>> db,
	                        CrustaceanWorkerCleaners* cleaners,
	                        UID storeID,
	                        CrustaceanWorkerCleaner cleaner,
	                        int64_t memoryLimit)
	  : db(db), cleaners(cleaners), storeID(storeID), cleaner(cleaner), memoryLimit(memoryLimit) {}

	CrustaceanOperation* ask() const {
		Reference<CommitProxyInfo> proxies(new CommitProxyInfo(db->get().client.commitProxies));
		return proxies->size() == 0 ? nullptr : toOperation(guarded([&] { return answered(proxies); }));
	}
	bool present() const { return fileExists(cleaner.filename); }
	Future<Void> remove() const {
		return crustaceanWorkerDeleteStore(cleaner.storeType, cleaner.filename, storeID, memoryLimit, db);
	}
	void strikeOff() { cleaners->erase(storeID); }

private:
	Future<Void> answered(Reference<CommitProxyInfo> proxies) const {
		GetStorageServerRejoinInfoRequest request(storeID, cleaner.locality.dcId());
		return success(basicLoadBalance(proxies, &CommitProxyInterface::getStorageServerRejoinInfo, request));
	}

	Reference<AsyncVar<ServerDBInfo>> db;
	CrustaceanWorkerCleaners* cleaners;
	UID storeID;
	CrustaceanWorkerCleaner cleaner;
	int64_t memoryLimit;
};

class CrustaceanWorkerLeftover : NonCopyable {
public:
	CrustaceanWorkerLeftover(KeyValueStoreType storeType,
	                         std::string filename,
	                         UID storeID,
	                         int64_t memoryLimit,
	                         Reference<AsyncVar<ServerDBInfo> const> db)
	  : storeType(storeType), filename(filename), storeID(storeID), memoryLimit(memoryLimit), db(db) {}

	CrustaceanOperation* initialize() {
		store = openKVStore(storeType, filename, storeID, memoryLimit, false, false, false, db, {});
		return toOperation(store->init());
	}
	void dispose() {
		store->dispose();
		CODE_PROBE(true, "Removed stale disk file");
	}

private:
	KeyValueStoreType storeType;
	std::string filename;
	UID storeID;
	int64_t memoryLimit;
	Reference<AsyncVar<ServerDBInfo> const> db;
	IKeyValueStore* store = nullptr;
};

extern "C" {
uint64_t crustacean_worker_keep_storage(CrustaceanWorkerPremises*,
                                        const CrustaceanWorkerTenant&,
                                        CrustaceanOperation* work,
                                        CrustaceanCompletion);
int32_t crustacean_worker_starts_apart(int32_t remoteStores, uint32_t engine);
uint64_t crustacean_worker_clean(CrustaceanWorkerRemains*,
                                 uint64_t first,
                                 uint64_t second,
                                 CrustaceanKey file,
                                 int32_t mostRetries,
                                 double interval,
                                 CrustaceanCompletion);
uint64_t crustacean_worker_delete_store(CrustaceanWorkerLeftover*,
                                        uint64_t first,
                                        uint64_t second,
                                        CrustaceanKey file,
                                        CrustaceanCompletion);
CrustaceanWorkerConsideration crustacean_worker_consider_storage(
    const CrustaceanWorkerStorageRequest&,
    CrustaceanWorkerSeed seed,
    const UID* partner,
    int32_t repeated,
    CrustaceanReignItems<CrustaceanWorkerNeighbor> running);

CrustaceanOutcome crustacean_worker_premises_file_name(const CrustaceanWorkerPremises* premises,
                                                       void* name,
                                                       CrustaceanWorkerNames add) {
	return attempted([&] { add(name, crustaceanWorkerKey(premises->fileName())); });
}
void crustacean_worker_premises_move_in(CrustaceanWorkerPremises* premises) {
	premises->moveIn();
}
void crustacean_worker_premises_move_out(CrustaceanWorkerPremises* premises) {
	premises->moveOut();
}
size_t crustacean_worker_premises_enlist_cleaner(CrustaceanWorkerPremises* premises) {
	return premises->enlistCleaner();
}
void crustacean_worker_premises_expect_reopening(CrustaceanWorkerPremises* premises) {
	premises->expectReopening();
}
CrustaceanOutcome crustacean_worker_premises_reopen(CrustaceanWorkerPremises* premises, int32_t ownProcess) {
	return attempted([&] { premises->reopen(ownProcess != 0); });
}
CrustaceanOutcome crustacean_worker_premises_restart(CrustaceanWorkerPremises* premises) {
	return attempted([&] { return premises->restart(); });
}
void crustacean_worker_premises_destroy(CrustaceanWorkerPremises* premises) {
	delete premises;
}

CrustaceanOperation* crustacean_worker_remains_ask(const CrustaceanWorkerRemains* remains) {
	return remains->ask();
}
int32_t crustacean_worker_remains_present(const CrustaceanWorkerRemains* remains) {
	return remains->present();
}
CrustaceanOperation* crustacean_worker_remains_delete(const CrustaceanWorkerRemains* remains) {
	return toOperation(guarded([&] { return remains->remove(); }));
}
void crustacean_worker_remains_strike_off(CrustaceanWorkerRemains* remains) {
	remains->strikeOff();
}
void crustacean_worker_remains_destroy(CrustaceanWorkerRemains* remains) {
	delete remains;
}

CrustaceanOutcome crustacean_worker_leftover_initialize(CrustaceanWorkerLeftover* leftover) {
	return attempted([&] { return leftover->initialize(); });
}
void crustacean_worker_leftover_dispose(CrustaceanWorkerLeftover* leftover) {
	leftover->dispose();
}
void crustacean_worker_leftover_destroy(CrustaceanWorkerLeftover* leftover) {
	delete leftover;
}
}

Future<Void> crustaceanWorkerKeepStorage(CrustaceanWorkerLease lease, Future<Void> work) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_worker_keep_storage(new CrustaceanWorkerPremises(lease),
		                                      { lease.id,
		                                        crustaceanWorkerKey(lease.filename),
		                                        storageEngineOf(lease.storeType),
		                                        SERVER_KNOBS->REMOTE_KV_STORE,
		                                        SERVER_KNOBS->REBOOT_KV_STORE_DELAY },
		                                      toOperation(work),
		                                      completion);
	});
}

Future<Void> crustaceanWorkerDeleteStore(KeyValueStoreType storeType,
                                         const std::string& filename,
                                         UID storeID,
                                         int64_t memoryLimit,
                                         Reference<AsyncVar<ServerDBInfo> const> db) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_worker_delete_store(
		    new CrustaceanWorkerLeftover(storeType, filename, storeID, memoryLimit, db),
		    storeID.first(),
		    storeID.second(),
		    crustaceanWorkerKey(filename),
		    completion);
	});
}

Future<Void> crustaceanWorkerClean(Reference<AsyncVar<ServerDBInfo>> db,
                                   CrustaceanWorkerCleaners* cleaners,
                                   UID storeID,
                                   const CrustaceanWorkerCleaner& cleaner,
                                   int64_t memoryLimit) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_worker_clean(new CrustaceanWorkerRemains(db, cleaners, storeID, cleaner, memoryLimit),
		                               storeID.first(),
		                               storeID.second(),
		                               crustaceanWorkerKey(cleaner.filename),
		                               SERVER_KNOBS->STORAGE_DISK_CLEANUP_MAX_RETRIES,
		                               SERVER_KNOBS->STORAGE_DISK_CLEANUP_RETRY_INTERVAL,
		                               completion);
	});
}

CrustaceanWorkerConsidered crustaceanWorkerConsiderStorage(const InitializeStorageRequest& request,
                                                           UID worker,
                                                           const CrustaceanWorkerTenants& running,
                                                           bool repeated) {
	std::vector<CrustaceanWorkerNeighbor> neighbors;
	for (const auto& [id, storeType] : running) {
		neighbors.push_back({ id, storageEngineOf(storeType) });
	}
	const CrustaceanWorkerStorageRequest asked{
		request.reqId, request.interfaceId, worker, storageEngineOf(request.storeType)
	};
	const UID partner = request.tssPairIDAndVersion.present() ? request.tssPairIDAndVersion.get().first : UID();
	const auto considered =
	    crustacean_worker_consider_storage(asked,
	                                       { request.seedTag.locality, request.seedTag.id },
	                                       request.tssPairIDAndVersion.present() ? &partner : nullptr,
	                                       repeated,
	                                       neighbors);
	return { { considered.notice, crustacean_loan_return }, considered.recruitment, asked };
}

bool crustaceanWorkerStartsApart(KeyValueStoreType storeType) {
	return crustacean_worker_starts_apart(SERVER_KNOBS->REMOTE_KV_STORE, storageEngineOf(storeType)) != 0;
}

void crustaceanWorkerDumpTokens(const StorageServerInterface& recruited) {
	DUMPTOKEN(recruited.getValue);
	DUMPTOKEN(recruited.getKey);
	DUMPTOKEN(recruited.getKeyValues);
	DUMPTOKEN(recruited.getMappedKeyValues);
	DUMPTOKEN(recruited.getShardState);
	DUMPTOKEN(recruited.waitMetrics);
	DUMPTOKEN(recruited.splitMetrics);
	DUMPTOKEN(recruited.getReadHotRanges);
	DUMPTOKEN(recruited.getRangeSplitPoints);
	DUMPTOKEN(recruited.getStorageMetrics);
	DUMPTOKEN(recruited.waitFailure);
	DUMPTOKEN(recruited.getQueuingMetrics);
	DUMPTOKEN(recruited.getKeyValueStoreType);
	DUMPTOKEN(recruited.watchValue);
	DUMPTOKEN(recruited.getKeyValuesStream);
	DUMPTOKEN(recruited.changeFeedStream);
	DUMPTOKEN(recruited.changeFeedPop);
	DUMPTOKEN(recruited.changeFeedVersionUpdate);
}
