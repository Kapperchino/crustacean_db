#include "values.h"

namespace sample {

TLogInterface tlog(int index) {
	TLogInterface log(uid(600 + index), uid(610 + index), locality(index));
	open(log.peekMessages, 620 + index);
	return log;
}

BackupInterface backupWorker(int index) {
	BackupInterface worker(locality(index));
	open(worker.waitFailure, 630 + index);
	return worker;
}

Reference<IReplicationPolicy> policy(int index) {
	Reference<IReplicationPolicy> one(new PolicyOne());
	Reference<IReplicationPolicy> zones(new PolicyAcross(3, "zoneid", one));
	switch (index % 4) {
	case 0:
		return Reference<IReplicationPolicy>();
	case 1:
		return one;
	case 2:
		return zones;
	default:
		return Reference<IReplicationPolicy>(new PolicyAnd(
		    { Reference<IReplicationPolicy>(new PolicyAcross(2, "dcid", zones)), one, zones }));
	}
}

TLogSet logSet(int size) {
	TLogSet logs;
	logs.tLogs = many(size, [](int index) {
		return index == 1 ? OptionalInterface<TLogInterface>(uid(640)) : OptionalInterface<TLogInterface>(tlog(index));
	});
	logs.logRouters = many(size, [](int index) {
		return index == 0 ? OptionalInterface<TLogInterface>(uid(641)) : OptionalInterface<TLogInterface>(tlog(index));
	});
	logs.backupWorkers = many(size, [](int index) {
		return index == 2 ? OptionalInterface<BackupInterface>(uid(642))
		                  : OptionalInterface<BackupInterface>(backupWorker(index));
	});
	logs.tLogWriteAntiQuorum = 643;
	logs.tLogReplicationFactor = 644;
	logs.tLogLocalities = many(size, locality);
	logs.tLogVersion = TLogVersion::V7;
	logs.tLogPolicy = policy(size);
	logs.isLocal = size != 1;
	logs.locality = -5;
	logs.startVersion = 645;
	logs.satelliteTagLocations =
	    many(size, [](int index) { return many(index, [](int place) { return 646 + place; }); });
	return logs;
}

OldTLogConf oldLogs(int size) {
	OldTLogConf logs;
	logs.tLogs = many(size, logSet);
	logs.epochBegin = 650;
	logs.epochEnd = 651;
	logs.recoverAt = 652;
	logs.logRouterTags = 653;
	logs.txsTags = 654;
	for (int index = 0; index < size; ++index) {
		logs.pseudoLocalities.insert(index - 8);
	}
	logs.epoch = 655;
	return logs;
}

LogSystemConfig logSystem(int size) {
	LogSystemConfig config(660);
	config.logSystemType = LogSystemType::tagPartitioned;
	config.tLogs = many(size, logSet);
	config.logRouterTags = 661;
	config.txsTags = 662;
	config.oldTLogs = many(size, oldLogs);
	config.expectedLogSets = 663;
	config.recruitmentID = uid(664);
	config.stopped = true;
	config.recoveredAt = maybe(size, Version(665));
	for (int index = 0; index < size; ++index) {
		config.pseudoLocalities.insert(index - 8);
	}
	config.oldestBackupEpoch = 666;
	return config;
}

ResolverInterface resolver(int index) {
	ResolverInterface resolver;
	resolver.uniqueID = uid(20 + index);
	resolver.locality = locality(index);
	open(resolver.resolve, 30 + index);
	open(resolver.metrics, 40 + index);
	open(resolver.split, 50 + index);
	open(resolver.waitFailure, 60 + index);
	open(resolver.txnState, 70 + index);
	return resolver;
}

CommitProxyInterface commitProxy(int index) {
	CommitProxyInterface proxy;
	proxy.processId = maybe(index, Standalone<StringRef>(numbered("process", index)));
	proxy.provisional = index == 1;
	open(proxy.commit, 80 + index);
	return proxy;
}

GrvProxyInterface grvProxy(int index) {
	GrvProxyInterface proxy;
	proxy.processId = maybe(index, Standalone<StringRef>(numbered("process", index)));
	proxy.provisional = index == 1;
	open(proxy.getConsistentReadVersion, 90 + index);
	return proxy;
}

MasterInterface master(int index) {
	MasterInterface master;
	master.locality = locality(index);
	open(master.waitFailure, 1 + index);
	return master;
}

DataDistributorInterface distributor(int index) {
	DataDistributorInterface distributor(locality(index), uid(700));
	open(distributor.waitFailure, 701);
	open(distributor.haltDataDistributor, 702);
	open(distributor.distributorSnapReq, 703);
	open(distributor.distributorExclCheckReq, 704);
	open(distributor.dataDistributorMetrics, 705);
	open(distributor.distributorSplitRange, 706);
	open(distributor.storageWigglerState, 707);
	open(distributor.triggerAudit, 708);
	open(distributor.tenantsOverStorageQuota, 709);
	return distributor;
}

RatekeeperInterface ratekeeper(int index) {
	RatekeeperInterface ratekeeper(locality(index), uid(710));
	open(ratekeeper.waitFailure, 711);
	open(ratekeeper.getRateInfo, 712);
	open(ratekeeper.haltRatekeeper, 713);
	open(ratekeeper.reportCommitCostEstimation, 714);
	return ratekeeper;
}

BlobManagerInterface blobManager(int index) {
	BlobManagerInterface manager(locality(index), uid(720), 721);
	open(manager.waitFailure, 722);
	open(manager.haltBlobManager, 723);
	open(manager.haltBlobGranules, 724);
	open(manager.blobManagerExclCheckReq, 725);
	open(manager.blobManagerBlockedReq, 726);
	return manager;
}

BlobMigratorInterface blobMigrator(int index) {
	BlobMigratorInterface migrator(locality(index), UID(730, BlobMigratorInterface::file_identifier));
	open(migrator.haltBlobMigrator, 731);
	open(migrator.waitFailure, 732);
	return migrator;
}

ConsistencyScanInterface consistencyScan(int index) {
	ConsistencyScanInterface scan(locality(index), uid(740));
	open(scan.waitFailure, 741);
	open(scan.haltConsistencyScan, 742);
	return scan;
}

EncryptKeyProxyInterface encryptKeyProxy(int index) {
	EncryptKeyProxyInterface proxy(locality(index), uid(750));
	open(proxy.waitFailure, 751);
	return proxy;
}

WorkerInterface worker(int index) {
	uint64_t base = 2000 + 100 * index;
	WorkerInterface worker(locality(index));
	open(worker.clientInterface.reboot, base);
	open(worker.clientInterface.profiler, base + 1);
	open(worker.clientInterface.setFailureInjection, base + 2);
	open(worker.tLog, base + 3);
	open(worker.master, base + 4);
	open(worker.commitProxy, base + 5);
	open(worker.grvProxy, base + 6);
	open(worker.dataDistributor, base + 7);
	open(worker.ratekeeper, base + 8);
	open(worker.blobManager, base + 9);
	open(worker.blobWorker, base + 10);
	open(worker.consistencyScan, base + 11);
	open(worker.blobMigrator, base + 12);
	open(worker.resolver, base + 13);
	open(worker.storage, base + 14);
	open(worker.logRouter, base + 15);
	open(worker.backup, base + 16);
	open(worker.encryptKeyProxy, base + 17);
	open(worker.debugPing, base + 18);
	open(worker.coordinationPing, base + 19);
	open(worker.waitFailure, base + 20);
	open(worker.setMetricsRate, base + 21);
	open(worker.eventLogRequest, base + 22);
	open(worker.traceBatchDumpRequest, base + 23);
	open(worker.diskStoreRequest, base + 24);
	open(worker.execReq, base + 25);
	open(worker.workerSnapReq, base + 26);
	open(worker.updateServerDBInfo, base + 27);
	open(worker.testerInterface.recruitments, base + 28);
	return worker;
}

ClusterControllerFullInterface controller() {
	ClusterControllerFullInterface controller;
	open(controller.clientInterface.openDatabase, 1000);
	open(controller.clientInterface.failureMonitoring, 1001);
	open(controller.clientInterface.databaseStatus, 1002);
	open(controller.clientInterface.ping, 1003);
	open(controller.clientInterface.getClientWorkers, 1004);
	open(controller.clientInterface.forceRecovery, 1005);
	open(controller.clientInterface.moveShard, 1006);
	open(controller.clientInterface.repairSystemData, 1007);
	open(controller.clientInterface.splitShard, 1008);
	open(controller.clientInterface.triggerAudit, 1009);
	open(controller.recruitFromConfiguration, 1010);
	open(controller.recruitRemoteFromConfiguration, 1011);
	open(controller.recruitStorage, 1012);
	open(controller.recruitBlobWorker, 1013);
	open(controller.registerWorker, 1014);
	open(controller.getWorkers, 1015);
	open(controller.registerMaster, 1016);
	open(controller.getServerDBInfo, 1017);
	open(controller.updateWorkerHealth, 1018);
	open(controller.tlogRejoin, 1019);
	open(controller.notifyBackupWorkerDone, 1020);
	open(controller.changeCoordinators, 1021);
	open(controller.getEncryptionAtRestMode, 1022);
	return controller;
}

DatabaseConfiguration configuration(int size) {
	static const std::pair<StringRef, StringRef> settings[] = { { "\xff/conf/commit_proxies"_sr, "3"_sr },
		                                                         { "\xff/conf/logs"_sr, "5"_sr },
		                                                         { "\xff/conf/resolvers"_sr, "2"_sr } };
	DatabaseConfiguration configuration;
	for (int index = 0; index < size; ++index) {
		configuration.set(settings[index].first, settings[index].second);
	}
	return configuration;
}

AddressExclusion exclusion(int index) {
	return AddressExclusion(address(index).ip, 4900 + index);
}

}

template class ReplyPromise<MasterInterface>;
template struct NetSAV<MasterInterface>;
template class RequestStream<RecruitMasterRequest, false>;
template struct NetNotifiedQueue<RecruitMasterRequest, false>;
template class RequestStream<InitializeCommitProxyRequest, false>;
template struct NetNotifiedQueue<InitializeCommitProxyRequest, false>;
template class RequestStream<InitializeGrvProxyRequest, false>;
template struct NetNotifiedQueue<InitializeGrvProxyRequest, false>;
template class RequestStream<RegisterMasterRequest, false>;
template struct NetNotifiedQueue<RegisterMasterRequest, false>;
template class RequestStream<GetServerDBInfoRequest, false>;
template struct NetNotifiedQueue<GetServerDBInfoRequest, false>;
