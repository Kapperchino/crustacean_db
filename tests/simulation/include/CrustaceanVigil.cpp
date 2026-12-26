#include "CrustaceanVigil.h"
#include "CrustaceanIncoming.h"
#include "fdbclient/BlobGranuleCommon.h"
#include "fdbclient/SystemData.h"
#include "fdbserver/BlobGranuleServerCommon.actor.h"
#include "fdbserver/ClusterRecovery.actor.h"
#include "fdbserver/LatencyBandConfig.h"
#include "fdbserver/SingletonRoles.h"
#include "flow/genericactors.actor.h"
#include "metacluster/MetaclusterMetrics.h"

void checkOutstandingRequests(ClusterControllerData*);

struct CrustaceanListing {
	CrustaceanKey process;
	int16_t kind, source;
};

struct CrustaceanEnlisted {
	CrustaceanKey process;
	int16_t initialKind, initialSource, kind, source;
};

struct CrustaceanEnlistedCollector {
	void* collected;
	void (*collect)(void* collected, CrustaceanEnlisted);
};

struct CrustaceanLatencyBands {
	CrustaceanItems<double> grv, read, commit;
	const int32_t* mostReadBytes;
	const int32_t* mostSelectorOffset;
	const int32_t* mostCommitBytes;
};

static LatencyBandConfig toLatencyBands(const CrustaceanLatencyBands& bands) {
	const auto limit = [](const int32_t* limit) { return limit ? Optional<int>(*limit) : Optional<int>(); };
	LatencyBandConfig config;
	config.grvConfig.bands.insert(bands.grv.first, bands.grv.first + bands.grv.count);
	config.readConfig.bands.insert(bands.read.first, bands.read.first + bands.read.count);
	config.commitConfig.bands.insert(bands.commit.first, bands.commit.first + bands.commit.count);
	config.readConfig.maxReadBytes = limit(bands.mostReadBytes);
	config.readConfig.maxKeySelectorOffset = limit(bands.mostSelectorOffset);
	config.commitConfig.maxCommitBytes = limit(bands.mostCommitBytes);
	return config;
}

struct CrustaceanStoredRow {
	CrustaceanKey key, value;
};

struct CrustaceanChapter {
	int64_t version;
	CrustaceanKey changes;
};

namespace {

using Stock = std::vector<StorageServerMetaInfo>;

ProcessClass toClass(int16_t kind, int16_t source) {
	return ProcessClass(ProcessClass::ClassType(kind), ProcessClass::ClassSource(source));
}

CrustaceanCluster toCluster(ClusterControllerData* cluster) {
	return { cluster,
		     { cluster->id.first(), cluster->id.second() },
		     toCrustacean(cluster->cx),
		     toCrustacean(cluster->db.db),
		     currentProtocolVersion().versionWithFlags(),
		     size_t(CLIENT_KNOBS->TOO_MANY) };
}

VersionHistory toHistory(const CrustaceanChapter& chapter) {
	VersionHistory history;
	if (chapter.changes.first) {
		ObjectReader reader(chapter.changes.first, IncludeVersion());
		reader.deserialize(history);
	}
	history.version = chapter.version;
	return history;
}

} // namespace

class CrustaceanAppeals {
public:
	CrustaceanAppeals(ClusterControllerData& cluster, const ClusterControllerFullInterface& interf)
	  : cluster(cluster), interf(interf) {}

	CrustaceanOperation* next() {
		return new CrustaceanIncoming<ForceRecoveryRequest>(interf.clientInterface.forceRecovery.getFuture(), request);
	}

	void acknowledge() const {
		TraceEvent("ForcedRecoveryStart", cluster.id)
		    .detail("ClusterControllerDcId", cluster.clusterControllerDcId)
		    .detail("DcId", request->dcId.printable());
	}

	bool isHere() const { return cluster.clusterControllerDcId == request->dcId; }

	void relocate() {
		cluster.desiredDcIds.set(std::vector<Optional<Key>>{ request->dcId, cluster.clusterControllerDcId });
	}

	void force() {
		cluster.db.forceRecovery = true;
		cluster.db.forceMasterFailure.trigger();
	}

	void conclude() {
		cluster.db.forceRecovery = false;
		request->reply.send(Void());
	}

private:
	ClusterControllerData& cluster;
	ClusterControllerFullInterface interf;
	Optional<ForceRecoveryRequest> request;
};

class CrustaceanEnquiries {
public:
	CrustaceanEnquiries(ClusterControllerData& cluster, const ClusterControllerFullInterface& interf)
	  : cluster(cluster), interf(interf) {}

	CrustaceanOperation* next() {
		return new CrustaceanIncoming<GetEncryptionAtRestModeRequest>(interf.getEncryptionAtRestMode.getFuture(),
		                                                              request);
	}

	void acknowledge() const { TraceEvent("HandleGetEncryptionAtRestModeStart").detail("TlogId", request->tlogId); }

	CrustaceanOperation* mode() const { return toOperation(success(cluster.encryptionAtRestMode.getFuture())); }

	void answer() const {
		GetEncryptionAtRestModeResponse response;
		response.mode = cluster.encryptionAtRestMode.getFuture().get();
		request->reply.send(response);
		TraceEvent("HandleGetEncryptionAtRestModeEnd").detail("TlogId", request->tlogId).detail("Mode", response.mode);
	}

private:
	ClusterControllerData& cluster;
	ClusterControllerFullInterface interf;
	Optional<GetEncryptionAtRestModeRequest> request;
};

extern "C" {

void crustacean_cluster_unique_id(uint64_t* id) {
	const UID drawn = deterministicRandom()->randomUniqueID();
	id[0] = drawn.first();
	id[1] = drawn.second();
}

void crustacean_cluster_list(ClusterControllerData* cluster, const CrustaceanListing* listings, size_t count) {
	cluster->id_class.clear();
	std::for_each(listings, listings + count, [&](const CrustaceanListing& listing) {
		cluster->id_class[Key(toRef(listing.process))] = toClass(listing.kind, listing.source);
	});
	cluster->gotProcessClasses = true;
}

void crustacean_cluster_enlisted(ClusterControllerData* cluster, CrustaceanEnlistedCollector collector) {
	for (const auto& [process, worker] : cluster->id_worker) {
		const ProcessClass& initial = worker.initialClass;
		const ProcessClass& current = worker.details.processClass;
		collector.collect(collector.collected,
		                  { process.present() ? toCrustacean(process.get()) : CrustaceanKey{ nullptr, 0 },
		                    int16_t(initial.classType()),
		                    int16_t(initial.classSource()),
		                    int16_t(current.classType()),
		                    int16_t(current.classSource()) });
	}
}

void crustacean_cluster_reassign(ClusterControllerData* cluster, CrustaceanKey process, int16_t kind, int16_t source) {
	const Optional<Key> key = process.first ? Optional<Key>(Key(toRef(process))) : Optional<Key>();
	WorkerInfo& worker = cluster->id_worker.find(key)->second;
	worker.details.processClass = toClass(kind, source);
	worker.priorityInfo.processClassFitness =
	    worker.details.processClass.machineClassFitness(ProcessClass::ClusterController);
	if (!worker.reply.isSet()) {
		worker.reply.send(RegisterWorkerReply(worker.details.processClass, worker.priorityInfo));
	}
}

CrustaceanOutcome crustacean_cluster_reconsider(ClusterControllerData* cluster) {
	return attempted([&] { checkOutstandingRequests(cluster); });
}

CrustaceanOutcome crustacean_cluster_adopt_bands(ClusterControllerData* cluster, const CrustaceanLatencyBands* bands) {
	return attempted([&] {
		auto& db = cluster->db;
		const Optional<LatencyBandConfig> config = bands ? toLatencyBands(*bands) : Optional<LatencyBandConfig>();
		ServerDBInfo info = db.serverInfo->get();
		if (config != info.latencyBandConfig) {
			TraceEvent("LatencyBandConfigChanged").detail("Present", config.present());
			info.id = deterministicRandom()->randomUniqueID();
			info.infoGeneration = ++db.dbInfoCount;
			info.latencyBandConfig = config;
			db.serverInfo->set(info);
		}
	});
}

CrustaceanOutcome crustacean_cluster_take_stock(const CrustaceanStoredRow* servers, size_t count) {
	return attempted([&] {
		auto stock = std::make_unique<Stock>();
		stock->reserve(count);
		std::for_each(servers, servers + count, [&](const CrustaceanStoredRow& row) {
			stock->push_back(StorageServerMetaInfo(decodeServerListValue(toRef(row.value))));
		});
		return stock.release();
	});
}
CrustaceanOutcome crustacean_cluster_label_stock(ClusterControllerData* cluster,
                                                 Stock* stock,
                                                 const CrustaceanStoredRow* details,
                                                 size_t count) {
	return attempted([&] {
		std::map<UID, StorageMetadataType> known;
		std::for_each(details, details + count, [&](const CrustaceanStoredRow& row) {
			known[decodeServerMetadataKey(toRef(row.key))] = decodeServerMetadataValue(toRef(row.value));
		});
		for (auto& server : *stock) {
			const auto found = known.find(server.id());
			if (found == known.end()) {
				TraceEvent(SevWarn, "StorageServerMetadataMissing", cluster->id).detail("ServerID", server.id());
			} else {
				server.metadata = found->second;
			}
		}
	});
}
void crustacean_cluster_display_stock(ClusterControllerData* cluster, Stock* stock) {
	cluster->storageStatusInfos = std::move(*stock);
}
void crustacean_cluster_drop_stock(Stock* stock) {
	delete stock;
}

CrustaceanOutcome crustacean_cluster_publish(ClusterControllerData* cluster,
                                             const CrustaceanChapter* chapters,
                                             size_t count) {
	return attempted([&] {
		auto& db = cluster->db;
		auto edition = std::make_unique<ClientDBInfo>(db.serverInfo->get().client);
		ClientDBInfo& client = *edition;
		client.history.clear();
		std::transform(chapters, chapters + count, std::back_inserter(client.history), toHistory);
		client.id = deterministicRandom()->randomUniqueID();
		ServerDBInfo info = db.serverInfo->get();
		info.id = deterministicRandom()->randomUniqueID();
		info.infoGeneration = ++db.dbInfoCount;
		info.client = client;
		db.serverInfo->set(info);
		db.clientInfo->set(client);
		return edition.release();
	});
}
void crustacean_cluster_drop_edition(ClientDBInfo* edition) {
	delete edition;
}

int32_t crustacean_cluster_granules(ClusterControllerData* cluster) {
	return cluster->db.blobGranulesEnabled.get();
}
void crustacean_cluster_set_granules(ClusterControllerData* cluster, int32_t enabled) {
	cluster->db.blobGranulesEnabled.set(enabled);
}
void crustacean_cluster_set_restoring(ClusterControllerData* cluster, int32_t restoring) {
	cluster->db.blobRestoreEnabled.set(restoring);
}
CrustaceanOutcome crustacean_cluster_restore_phase(CrustaceanKey command) {
	uint64_t phase = 0;
	CrustaceanOutcome outcome = attempted([&] { phase = decodeBlobRestoreState(toRef(command)).phase; });
	outcome.value = phase;
	return outcome;
}
CrustaceanOperation* crustacean_cluster_begin_migration(ClusterControllerData* cluster) {
	return toOperation(guarded([&] {
		return BlobRestoreController::updateState(
		    makeReference<BlobRestoreController>(cluster->cx, normalKeys), STARTING_MIGRATOR, {});
	}));
}
CrustaceanOutcome crustacean_cluster_halt_granules(ClusterControllerData* cluster) {
	return attempted([&] {
		const auto& manager = cluster->db.serverInfo->get().blobManager;
		if (manager.present()) {
			BlobManagerSingleton(manager).haltBlobGranules(*cluster, manager.get().locality.processId());
		}
		const auto& migrator = cluster->db.serverInfo->get().blobMigrator;
		if (migrator.present()) {
			BlobMigratorSingleton(migrator).halt(*cluster, migrator.get().locality.processId());
		}
	});
}
void* crustacean_cluster_restore_refusal() {
	return new Standalone<StringRef>(
	    blobRestoreCommandValueFor(BlobRestoreState("Blob granules should be enabled first."_sr)));
}

int32_t crustacean_cluster_durable_id(ClusterControllerData* cluster, uint64_t* id) {
	const Optional<UID> durable = cluster->clusterId->get();
	id[0] = durable.present() ? durable.get().first() : 0;
	id[1] = durable.present() ? durable.get().second() : 0;
	return durable.present();
}
int32_t crustacean_cluster_is_named(ClusterControllerData* cluster) {
	return cluster->db.serverInfo->get().client.clusterId.isValid();
}
void crustacean_cluster_announce(ClusterControllerData* cluster, const uint64_t* id) {
	const UID clusterId(id[0], id[1]);
	ServerDBInfo info = cluster->db.serverInfo->get();
	info.id = deterministicRandom()->randomUniqueID();
	info.client.clusterId = clusterId;
	cluster->db.serverInfo->set(info);
	ClientDBInfo client = cluster->db.clientInfo->get();
	client.id = deterministicRandom()->randomUniqueID();
	client.clusterId = clusterId;
	cluster->db.clientInfo->set(client);
}

int32_t crustacean_cluster_manages_others(ClusterControllerData* cluster) {
	return cluster->db.clusterType == ClusterType::METACLUSTER_MANAGEMENT;
}
CrustaceanOperation* crustacean_cluster_change(ClusterControllerData* cluster) {
	return toOperation(cluster->db.serverInfo->onChange());
}
CrustaceanOperation* crustacean_cluster_count(ClusterControllerData* cluster) {
	return toOperation(guarded([&] {
		return store(cluster->db.metaclusterMetrics,
		             metacluster::MetaclusterMetrics::getMetaclusterMetrics(cluster->cx));
	}));
}

CrustaceanOperation* crustacean_appeals_next(CrustaceanAppeals* appeals) {
	return appeals->next();
}
void crustacean_appeals_acknowledge(CrustaceanAppeals* appeals) {
	appeals->acknowledge();
}
int32_t crustacean_appeals_here(CrustaceanAppeals* appeals) {
	return appeals->isHere();
}
void crustacean_appeals_relocate(CrustaceanAppeals* appeals) {
	appeals->relocate();
}
void crustacean_appeals_force(CrustaceanAppeals* appeals) {
	appeals->force();
}
void crustacean_appeals_conclude(CrustaceanAppeals* appeals) {
	appeals->conclude();
}
void crustacean_appeals_drop(CrustaceanAppeals* appeals) {
	delete appeals;
}

CrustaceanOperation* crustacean_enquiries_next(CrustaceanEnquiries* enquiries) {
	return enquiries->next();
}
void crustacean_enquiries_acknowledge(CrustaceanEnquiries* enquiries) {
	enquiries->acknowledge();
}
CrustaceanOperation* crustacean_enquiries_mode(CrustaceanEnquiries* enquiries) {
	return enquiries->mode();
}
void crustacean_enquiries_answer(CrustaceanEnquiries* enquiries) {
	enquiries->answer();
}
void crustacean_enquiries_drop(CrustaceanEnquiries* enquiries) {
	delete enquiries;
}
}

Future<Void> crustaceanKeepVigil(ClusterControllerData* cluster, CrustaceanVigilDuty duty) {
	const CrustaceanRhythm rhythm{ SERVER_KNOBS->TIME_KEEPER_DELAY, SERVER_KNOBS->TIME_KEEPER_MAX_ENTRIES };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_keep_vigil(toCluster(cluster), duty, rhythm, completion);
	});
}

Future<int64_t> crustaceanClaimEpoch(ClusterControllerData* cluster) {
	return CrustaceanActor<int64_t>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_claim_epoch(toCluster(cluster), completion); });
}

Future<Void> crustaceanAnswerAppeals(ClusterControllerData* cluster, const ClusterControllerFullInterface& interf) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_answer_appeals(toCluster(cluster),
		                                 new CrustaceanAppeals(*cluster, interf),
		                                 SERVER_KNOBS->FORCE_RECOVERY_CHECK_DELAY,
		                                 completion);
	});
}

Future<Void> crustaceanAnswerEnquiries(ClusterControllerData* cluster, const ClusterControllerFullInterface& interf) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_answer_enquiries(new CrustaceanEnquiries(*cluster, interf), completion);
	});
}
