#pragma once
#include "CrustaceanAddress.h"
#include "CrustaceanItems.h"
#include "fdbserver/ClusterController.actor.h"

struct CrustaceanReignAttribute {
	CrustaceanKey name, value;
};
struct CrustaceanWorker {
	CrustaceanKey process;
	uint64_t id[2];
	CrustaceanReignItems<CrustaceanReignAttribute> locality;
	CrustaceanReignContact contact;
	int32_t processClass, reach, recovered, degraded, standing, singleton, withdrawn;
};
struct CrustaceanReplication {
	int32_t required, wanted;
	CrustaceanKey policy;
};
struct CrustaceanSatellite {
	CrustaceanKey dataCenter;
	int32_t priority, logs;
};
struct CrustaceanSatelliteMode {
	int32_t replicas, dataCenters;
	CrustaceanKey policy;
};
struct CrustaceanReignRegion {
	CrustaceanKey dataCenter;
	int32_t priority, satelliteLogs;
	CrustaceanSatelliteMode mode, fallback;
	CrustaceanReignItems<CrustaceanSatellite> satellites;
};
struct CrustaceanConfiguration {
	CrustaceanReplication logs, remoteLogs;
	CrustaceanKey storage;
	int32_t commitProxies, grvProxies, resolvers, logRouters, backups, usableRegions;
	CrustaceanReignItems<CrustaceanReignRegion> regions;
};
struct CrustaceanExpectations {
	int32_t log, logRouter, commitProxy, grvProxy, resolver, selections, generations;
};

enum class CrustaceanPost : int32_t {
	Storage,
	Log,
	SatelliteLog,
	OldLogRouter,
	CommitProxy,
	GrvProxy,
	Resolver,
	Backup,
	LogRouter,
	Count
};

struct CrustaceanScene {
	uint64_t id[2];
	CrustaceanReignItems<CrustaceanWorker> workers;
	CrustaceanKey controller, dataCenter, master;
	int32_t lag;
	int64_t versionDifference;
	int32_t patient, remotePatient;
	CrustaceanConfiguration configuration;
	CrustaceanExpectations expectations;
	void* context;
	void (*prefer)(void* context, CrustaceanReignItems<CrustaceanKey> dataCenters);
	void (*hire)(void* context, CrustaceanPost post, size_t worker);
};
struct CrustaceanCount {
	CrustaceanKey process;
	int32_t count;
};
struct CrustaceanVacancy {
	CrustaceanKey dataCenter;
	int32_t role, unacceptable, steady;
	CrustaceanReignItems<CrustaceanCount> used, sharing;
};
struct CrustaceanLead {
	CrustaceanOutcome outcome;
	int32_t fitness, used;
};
struct CrustaceanRequest {
	int32_t storageMissing, oldLogRouters;
};
struct CrustaceanRemoteRequest {
	CrustaceanKey dataCenter;
	int32_t logRouters;
	CrustaceanReignItems<std::array<uint64_t, 2>> passedOver;
};
struct CrustaceanStorageRequest {
	CrustaceanReignItems<CrustaceanKey> excludedZones, dataCenters;
	CrustaceanReignItems<int32_t> barriers;
	int32_t critical;
};
struct CrustaceanReignLogSet {
	int32_t place;
	CrustaceanKey policy;
	CrustaceanReignItems<CrustaceanKey> logs, routers, backups;
};
struct CrustaceanIncumbents {
	int32_t stage;
	CrustaceanKey master;
	int32_t masterExcluded, remoteHealthy;
	CrustaceanReignItems<CrustaceanReignLogSet> logSets;
	CrustaceanReignItems<CrustaceanKey> commitProxies, grvProxies, resolvers;
};

enum class CrustaceanOffice : int32_t {
	Ratekeeper,
	DataDistributor,
	ConsistencyScan,
	BlobManager,
	BlobMigrator,
	EncryptKeyProxy
};
struct CrustaceanChair {
	CrustaceanOffice office;
	int32_t held, recruiting;
	CrustaceanKey process;
	uint64_t holder[2], recruit[2];
};
struct CrustaceanCabinet {
	CrustaceanReignItems<CrustaceanKey> staff;
	CrustaceanReignItems<CrustaceanChair> chairs;
	void* context;
	void (*replace)(void* context, CrustaceanOffice);
};

extern "C" {
int32_t crustacean_fitness(int32_t processClass, int32_t role);
CrustaceanOutcome crustacean_place(const CrustaceanScene&, CrustaceanRequest);
CrustaceanOutcome crustacean_place_remote(const CrustaceanScene&, const CrustaceanRemoteRequest&);
CrustaceanLead crustacean_recruit(const CrustaceanScene&, const CrustaceanVacancy&);
int32_t crustacean_best_fitness(CrustaceanReignItems<CrustaceanWorker>, int32_t role, CrustaceanKey dataCenter);
CrustaceanOutcome crustacean_storage_host(CrustaceanReignItems<CrustaceanWorker>, const CrustaceanStorageRequest&);
CrustaceanOutcome crustacean_blob_host(CrustaceanReignItems<CrustaceanWorker>,
                                       CrustaceanKey dataCenter,
                                       CrustaceanReignItems<int32_t> barriers);
CrustaceanOutcome crustacean_judge(const CrustaceanScene&,
                                   const CrustaceanIncumbents&,
                                   CrustaceanReignItems<CrustaceanKey> preferred);
CrustaceanOutcome crustacean_relieve_stall(const CrustaceanScene&,
                                           int32_t stage,
                                           CrustaceanReignItems<CrustaceanKey> preferred);
CrustaceanOutcome crustacean_reshuffle(const CrustaceanScene&, const CrustaceanCabinet&);
}

class CrustaceanRecruitment : NonCopyable {
public:
	using Label = Optional<Standalone<StringRef>>;
	using Counts = std::map<Label, int>;

	CrustaceanRecruitment(ClusterControllerData& cluster, const DatabaseConfiguration& configuration);

	RecruitFromConfigurationReply place(const RecruitFromConfigurationRequest&);
	RecruitRemoteFromConfigurationReply placeRemote(const RecruitRemoteFromConfigurationRequest&);
	WorkerFitnessInfo recruit(const Label& dataCenter,
	                          ProcessClass::ClusterRole role,
	                          ProcessClass::Fitness unacceptable,
	                          Counts& used,
	                          const Counts& sharing,
	                          bool steady);
	ProcessClass::Fitness bestFitness(ProcessClass::ClusterRole role);
	WorkerDetails storageHost(const RecruitStorageRequest&);
	WorkerDetails blobHost(const RecruitBlobWorkerRequest&);
	bool betterMasterExists();
	void relieveStall();
	void reshuffleSingletons();

private:
	void muster();
	CrustaceanWorker describe(const Label& process, const WorkerInfo&);
	CrustaceanReignRegion describe(const RegionInfo&);
	CrustaceanReignLogSet describe(const TLogSet&);
	template <class Interface>
	CrustaceanChair describe(CrustaceanOffice, const Optional<Interface>&, const Optional<UID>& recruit);
	void replace(CrustaceanOffice);
	CrustaceanScene scene();
	CrustaceanKey text(const std::string&);
	CrustaceanKey text(const Reference<IReplicationPolicy>&);
	CrustaceanKey keep(const Label&);
	std::vector<CrustaceanKey> preferred() const;
	std::vector<int32_t> barriers(const std::vector<AddressExclusion>&) const;
	const WorkerDetails& worker(uint64_t index) const;
	std::vector<WorkerInterface> hired(CrustaceanPost) const;

	ClusterControllerData& cluster;
	const DatabaseConfiguration& configuration;
	std::vector<const WorkerInfo*> infos;
	std::vector<CrustaceanWorker> workers;
	std::vector<CrustaceanReignRegion> regions;
	std::list<std::vector<CrustaceanReignAttribute>> localities;
	std::list<std::vector<CrustaceanSatellite>> satellites;
	std::list<std::vector<CrustaceanKey>> labels;
	std::list<std::string> texts;
	std::list<Label> kept;
	std::array<std::vector<WorkerInterface>, size_t(CrustaceanPost::Count)> posts;
};
