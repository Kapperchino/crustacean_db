#pragma once
#include "CrustaceanBytes.h"

struct CrustaceanConfigurationNumbers {
	int32_t initialized;
	int32_t commitProxies, grvProxies, resolvers, logs;
	int32_t autoCommitProxies, autoGrvProxies, autoResolvers, autoLogs;
	int32_t logReplicas, logAntiQuorum, logVersion, logEngine, logSpill;
	int32_t storageReplicas, storageEngine, testStorages, testEngine;
	int32_t logRouters, remoteLogs, remoteLogReplicas, usableRegions, repopulateAntiQuorum;
	int32_t backupWorkers, wiggleSpeed, wiggleEngine, migration, blobGranules, tenantMode, encryptionMode;
};

struct CrustaceanUsualConfiguration {
	int32_t commitProxies, grvProxies, resolvers, logs;
	int32_t mostGrvProxies, commitProxiesForEachGrvProxy;
};

enum class CrustaceanConfigurationAssignment : int32_t {
	Refused,
	Done,
	SplitProxies,
	StoragePolicy,
	LogPolicy,
	RemoteLogPolicy,
	Regions,
	WiggleLocality,
	TenantMode,
	EncryptionMode,
};

struct CrustaceanStoredProxies {
	int32_t commit, grv, both;
};

struct CrustaceanConfiguredSatellite {
	CrustaceanKey datacenter;
	int32_t priority, logs;
};

struct CrustaceanSatelliteSpread {
	int32_t replicas, usableDatacenters, antiQuorum;
};

struct CrustaceanConfiguredRegion {
	CrustaceanKey datacenter;
	int32_t priority, satelliteLogs;
	CrustaceanSatelliteSpread spread, fallback;
	const CrustaceanKey *policy, *fallbackPolicy;
	CrustaceanItems<CrustaceanConfiguredSatellite> satellites;
};

struct CrustaceanSatellitePlacement {
	int32_t datacenters, zones;
};

struct CrustaceanRegionPlan {
	CrustaceanKey datacenter;
	int32_t priority, satelliteLogs;
	CrustaceanSatelliteSpread spread;
	CrustaceanSatellitePlacement placement;
	CrustaceanSatelliteSpread fallback;
	CrustaceanSatellitePlacement fallbackPlacement;
	CrustaceanItems<CrustaceanConfiguredSatellite> satellites;
};

struct CrustaceanWholeConfiguration {
	CrustaceanConfigurationNumbers numbers;
	const CrustaceanKey *storagePolicy, *logPolicy, *remoteLogPolicy;
	CrustaceanItems<CrustaceanConfiguredRegion> regions;
};

struct CrustaceanConfigurationNames {
	CrustaceanKey logEngine, storageEngine, testEngine, wiggleEngine, wiggleLocality;
	CrustaceanKey migration, tenantMode, encryptionMode;
};

struct CrustaceanConfigurationOverrides {
	const void* configuration;
	int32_t (*holds)(const void* configuration, CrustaceanKey name);
};

enum class CrustaceanPolicyDetail : int32_t { Shown, Hidden };

extern "C" {
CrustaceanConfigurationAssignment crustacean_configuration_assign(CrustaceanConfigurationNumbers*,
                                                                  CrustaceanKey name,
                                                                  CrustaceanKey value);
void crustacean_configuration_split_proxies(CrustaceanConfigurationNumbers*,
                                            CrustaceanStoredProxies,
                                            CrustaceanUsualConfiguration);
int32_t crustacean_configuration_is_valid(const CrustaceanWholeConfiguration*, int32_t isLocalityReadable);
void crustacean_configuration_document(const CrustaceanWholeConfiguration*,
                                       const CrustaceanConfigurationNames*,
                                       CrustaceanUsualConfiguration,
                                       CrustaceanPolicyDetail,
                                       CrustaceanConfigurationOverrides,
                                       CrustaceanCollector<CrustaceanKey> document);
void crustacean_configuration_read_regions(CrustaceanKey document, CrustaceanCollector<CrustaceanRegionPlan>);
void crustacean_configuration_regions(const CrustaceanWholeConfiguration*, CrustaceanCollector<CrustaceanKey> regions);
}
