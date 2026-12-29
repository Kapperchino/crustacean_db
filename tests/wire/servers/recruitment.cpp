#include "fdbserver/WorkerInterface.actor.h"

#include "../harness.h"
#include "areas.h"
#include "values.h"

namespace {

std::vector<WorkerInterface> single(int size, int index) {
	return many(std::min(size, 2), [&](int) { return sample::worker(index); });
}

LifetimeToken lifetime(int base) {
	LifetimeToken token;
	token.ccID = uid(base);
	token.count = base + 1;
	return token;
}

std::vector<Optional<Standalone<StringRef>>> places(std::string const& name, int size) {
	return many(size, [&](int index) {
		return index == 1 ? Optional<Standalone<StringRef>>()
		                  : Optional<Standalone<StringRef>>(numbered(name, index));
	});
}

void recruiting() {
	each_answer("recruited", [](int size) {
		RecruitFromConfigurationReply reply;
		reply.tLogs = many(size, sample::worker);
		reply.satelliteTLogs = single(size, 3);
		reply.commitProxies = single(size, 4);
		reply.grvProxies = single(size, 5);
		reply.resolvers = single(size, 6);
		reply.storageServers = single(size, 7);
		reply.oldLogRouters = single(size, 8);
		reply.backupWorkers = single(size, 9);
		reply.dcId = maybe(size, Key("dc"_sr));
		reply.satelliteFallback = true;
		return reply;
	});
	each("recruit", [](int size) {
		return awaiting(RecruitFromConfigurationRequest(sample::configuration(size), true, 1), 2);
	});
	each_answer("remote_recruited", [](int size) {
		RecruitRemoteFromConfigurationReply reply;
		reply.remoteTLogs = many(size, sample::worker);
		reply.logRouters = single(size, 3);
		reply.dbgId = maybe(size, uid(3));
		return reply;
	});
	each("recruit_remote", [](int size) {
		RecruitRemoteFromConfigurationRequest request(
		    sample::configuration(size), maybe(size, Key("dc"_sr)), 4, many(size, [](int index) { return uid(5 + index); }));
		request.dbgId = maybe(size, uid(8));
		return awaiting(request, 9);
	});
	RecruitStorageReply storage;
	storage.worker = sample::worker(1);
	storage.processClass = ProcessClass(ProcessClass::StorageClass, ProcessClass::AutoSource);
	answer("storage_recruited", storage);
	each("recruit_storage", [](int size) {
		RecruitStorageRequest request;
		request.excludeMachines = places("machine", size);
		request.excludeAddresses = many(size, sample::exclusion);
		request.includeDCs = places("dc", size);
		request.criticalRecruitment = true;
		return awaiting(request, 10);
	});
	RecruitBlobWorkerReply blob;
	blob.worker = sample::worker(2);
	blob.processClass = ProcessClass(ProcessClass::BlobWorkerClass, ProcessClass::DBSource);
	answer("blob_worker_recruited", blob);
	each("recruit_blob_worker", [](int size) {
		RecruitBlobWorkerRequest request;
		request.excludeAddresses = many(size, sample::exclusion);
		return awaiting(request, 11);
	});
}

void logging() {
	each("log", [](int size) {
		InitializeTLogRequest request;
		request.recruitmentID = uid(12);
		request.recoverFrom = sample::logSystem(size > 0 ? 1 : 0);
		request.recoverAt = 13;
		request.knownCommittedVersion = 14;
		request.epoch = 15;
		request.recoverTags = tags(size);
		request.allTags = many(size, [](int index) { return Tag(index, 516 + index); });
		request.logVersion = TLogVersion::V6;
		request.storeType = KeyValueStoreType::SSD_BTREE_V2;
		request.spillType = size == 1 ? TLogSpillType::VALUE : TLogSpillType::REFERENCE;
		request.remoteTag = Tag(-3, 519);
		request.locality = -2;
		request.isPrimary = true;
		request.startVersion = 20;
		request.logRouterTags = 21;
		request.txsTags = 22;
		request.recoveryTransactionVersion = 23;
		request.oldGenerationRecoverAtVersions = many(size, [](int index) { return Version(24 + index); });
		return awaiting(request, 27);
	});
	each("log_router", [](int size) {
		InitializeLogRouterRequest request;
		request.recoveryCount = 28;
		request.routerTag = Tag(-2, 529);
		request.startVersion = 30;
		request.tLogLocalities = many(size, locality);
		request.tLogPolicy = sample::policy(size);
		request.locality = 3;
		return awaiting(request, 31);
	});
	answer("backup_ready", InitializeBackupReply(sample::backupWorker(1), 32));
	each("backup", [](int size) {
		InitializeBackupRequest request(uid(33));
		request.recruitedEpoch = 34;
		request.backupEpoch = 35;
		request.routerTag = Tag(-2, 536);
		request.totalTags = 37;
		request.startVersion = 38;
		request.endVersion = maybe(size, Version(39));
		return awaiting(request, 40);
	});
}

void committing() {
	RecruitMasterRequest sequencer;
	sequencer.lifetime = lifetime(41);
	sequencer.forceRecovery = true;
	visit("master", awaiting(sequencer, 43));
	InitializeCommitProxyRequest commit;
	commit.master = sample::master(1);
	commit.masterLifetime = lifetime(44);
	commit.recoveryCount = 46;
	commit.recoveryTransactionVersion = 47;
	commit.firstProxy = true;
	commit.encryptMode = EncryptionAtRestMode::CLUSTER_AWARE;
	commit.commitProxyIndex = 548;
	visit("commit_proxy", awaiting(commit, 49));
	InitializeGrvProxyRequest grv;
	grv.master = sample::master(2);
	grv.masterLifetime = lifetime(50);
	grv.recoveryCount = 52;
	visit("grv_proxy", awaiting(grv, 53));
	InitializeResolverRequest resolver;
	resolver.masterLifetime = lifetime(54);
	resolver.recoveryCount = 56;
	resolver.commitProxyCount = 57;
	resolver.resolverCount = 58;
	resolver.masterId = uid(59);
	resolver.encryptMode = EncryptionAtRestMode::DOMAIN_AWARE;
	visit("resolver", awaiting(resolver, 60));
}

void serving() {
	visit("distributor", awaiting(InitializeDataDistributorRequest(uid(61)), 62));
	visit("ratekeeper", awaiting(InitializeRatekeeperRequest(uid(63)), 64));
	visit("consistency_scan", awaiting(InitializeConsistencyScanRequest(uid(65)), 66));
	visit("blob_manager", awaiting(InitializeBlobManagerRequest(uid(67), 68), 69));
	visit("blob_migrator", awaiting(InitializeBlobMigratorRequest(uid(70)), 71));
	InitializeStorageReply stored;
	stored.interf = StorageServerInterface(uid(72));
	open(stored.interf.getValue, 73);
	stored.addedVersion = 74;
	answer("storage_ready", stored);
	each("storage", [](int size) {
		InitializeStorageRequest request;
		request.seedTag = Tag(1, 575);
		request.reqId = uid(76);
		request.interfaceId = uid(77);
		request.storeType = KeyValueStoreType::SSD_ROCKSDB_V1;
		request.tssPairIDAndVersion = maybe(size, std::pair<UID, Version>(uid(78), 79));
		request.initialClusterVersion = 80;
		request.encryptMode = EncryptionAtRestMode::DOMAIN_AWARE;
		return awaiting(request, 81);
	});
	each_answer("blob_worker_ready", [](int size) {
		InitializeBlobWorkerReply reply;
		reply.interf = BlobWorkerInterface(locality(size), uid(82));
		open(reply.interf.waitFailure, 83);
		return reply;
	});
	InitializeBlobWorkerRequest blob;
	blob.reqId = uid(84);
	blob.interfaceId = uid(85);
	blob.storeType = KeyValueStoreType::MEMORY_RADIXTREE;
	blob.encryptMode = EncryptionAtRestMode::CLUSTER_AWARE;
	visit("blob_worker", awaiting(blob, 86));
	InitializeEncryptKeyProxyRequest keys;
	keys.reqId = uid(87);
	keys.interfaceId = uid(88);
	keys.encryptMode = EncryptionAtRestMode::DOMAIN_AWARE;
	visit("encrypt_key_proxy", awaiting(keys, 89));
}

}

void recruitment() {
	recruiting();
	logging();
	committing();
	serving();
}
