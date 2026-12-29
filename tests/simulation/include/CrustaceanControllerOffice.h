#pragma once
#include "CrustaceanAccession.h"
#include "CrustaceanAttendance.h"
#include "CrustaceanBroadcast.h"
#include "CrustaceanLag.h"
#include "CrustaceanOffice.h"
#include "CrustaceanPetitions.h"
#include "CrustaceanPrecedence.h"
#include "CrustaceanRecruitment.h"
#include "CrustaceanRegistration.h"
#include "CrustaceanReign.h"
#include "CrustaceanReview.h"
#include "CrustaceanVigil.h"
#include "CrustaceanWarden.h"
#include "CrustaceanInspection.h"

WorkerDetails ClusterControllerData::getStorageWorker(RecruitStorageRequest const& req) {
	return CrustaceanRecruitment(*this, db.config).storageHost(req);
}

WorkerDetails ClusterControllerData::getBlobWorker(RecruitBlobWorkerRequest const& req) {
	return CrustaceanRecruitment(*this, db.config).blobHost(req);
}

ProcessClass::Fitness ClusterControllerData::getBestFitnessForRoleInDatacenter(ProcessClass::ClusterRole role) {
	return CrustaceanRecruitment(*this, db.config).bestFitness(role);
}

WorkerFitnessInfo ClusterControllerData::getWorkerForRoleInDatacenter(
    Optional<Standalone<StringRef>> const& dcId,
    ProcessClass::ClusterRole role,
    ProcessClass::Fitness unacceptableFitness,
    DatabaseConfiguration const& conf,
    std::map<Optional<Standalone<StringRef>>, int>& id_used,
    std::map<Optional<Standalone<StringRef>>, int> preferredSharing,
    bool checkStable) {
	return CrustaceanRecruitment(*this, conf)
	    .recruit(dcId, role, unacceptableFitness, id_used, preferredSharing, checkStable);
}

RecruitRemoteFromConfigurationReply ClusterControllerData::findRemoteWorkersForConfiguration(
    RecruitRemoteFromConfigurationRequest const& req) {
	return CrustaceanRecruitment(*this, req.configuration).placeRemote(req);
}

RecruitFromConfigurationReply ClusterControllerData::findWorkersForConfiguration(
    RecruitFromConfigurationRequest const& req) {
	return CrustaceanRecruitment(*this, req.configuration).place(req);
}

void ClusterControllerData::checkRecoveryStalled() {
	if (db.recoveryStalled) {
		CrustaceanRecruitment(*this, db.config).relieveStall();
	}
}

bool ClusterControllerData::betterMasterExists() {
	return CrustaceanRecruitment(*this, db.config).betterMasterExists();
}

static void noteRecovery(ClusterControllerData* self) {
	CrustaceanWarden::of(*self).noteRecovery();
}

static void recordWorkerHealth(ClusterControllerData* self, const UpdateWorkerHealthRequest& req) {
	CrustaceanWarden::of(*self).record(req);
}

static Future<Void> watchWorkerHealth(ClusterControllerData* self) {
	return CrustaceanWarden::of(*self).watchWorkers();
}

static Future<Void> watchRemoteHealth(ClusterControllerData* self) {
	return CrustaceanWarden::of(*self).watchRemote();
}

static Future<Void> watchDatabase(ClusterControllerData* cluster,
                                  ClusterControllerData::DBInfo* db,
                                  ServerCoordinators coordinators) {
	return crustaceanReign(cluster, db, coordinators);
}

void checkBetterSingletons(ClusterControllerData* self) {
	if (self->masterProcessId.present() &&
	    self->db.serverInfo->get().recoveryState >= RecoveryState::ACCEPTING_COMMITS) {
		CrustaceanRecruitment(*self, self->db.config).reshuffleSingletons();
	}
}

static Future<Void> reviewRequests(ClusterControllerData* self) {
	return crustaceanReview(self);
}

static Future<Void> reviewRemoteRequests(ClusterControllerData* self) {
	return crustaceanReviewRemote(self);
}

void checkOutstandingRequests(ClusterControllerData* self) {
	if (self->outstandingRemoteRequestChecker.isReady()) {
		self->outstandingRemoteRequestChecker = reviewRemoteRequests(self);
	}

	if (self->outstandingRequestChecker.isReady()) {
		self->outstandingRequestChecker = reviewRequests(self);
	}
}

static void registerMaster(ClusterControllerData* self, RegisterMasterRequest const& req) {
	crustaceanRegisterMaster(self, req);
}

#include "CrustaceanEnrolment.h"

static Future<Void> followDesiredDatacenters(ClusterControllerData* self) {
	return crustaceanFollowDesired(self);
}

static Future<Void> followProposedDatacenters(ClusterControllerData* self) {
	return crustaceanFollowProposals(self);
}
static void invalidateExcludedProcessComplaints(ClusterControllerData* self) {
	if (!SERVER_KNOBS->CC_INVALIDATE_EXCLUDED_PROCESSES) {
		return;
	}
	for (const auto& addr : self->excludedDegradedServers) {
		self->workerHealth.erase(addr);
	}
}

static Future<Void> keepEncryptKeyProxy(ClusterControllerData* self) {
	return crustaceanKeepEncryptKeyProxy(self);
}

static Future<Void> trackLag(ClusterControllerData* self) {
	return crustaceanTrackLag(self);
}

static Future<Void> keepDataDistributor(ClusterControllerData* self) {
	return crustaceanKeepDataDistributor(self);
}

static Future<Void> keepRatekeeper(ClusterControllerData* self) {
	return crustaceanKeepRatekeeper(self);
}

static Future<Void> keepBlobManager(ClusterControllerData* self) {
	return crustaceanKeepBlobManager(self);
}

static Future<Void> keepBlobMigrator(ClusterControllerData* self) {
	return crustaceanKeepBlobMigrator(self);
}

static Future<Void> keepConsistencyScan(ClusterControllerData* self) {
	return crustaceanKeepConsistencyScan(self);
}

static Future<Void> broadcastInfo(ClusterControllerData* self) {
	return crustaceanBroadcastInfo(self);
}

static Future<Void> keepTime(ClusterControllerData* self) {
	return crustaceanKeepVigil(self, CrustaceanVigilDuty::Time);
}

static Future<Void> watchClasses(ClusterControllerData* self) {
	return crustaceanKeepVigil(self, CrustaceanVigilDuty::Classes);
}

static Future<Void> watchLatencyBands(ClusterControllerData* self) {
	return crustaceanKeepVigil(self, CrustaceanVigilDuty::LatencyBands);
}

static Future<Void> watchStorageServers(ClusterControllerData* self) {
	return crustaceanKeepVigil(self, CrustaceanVigilDuty::StorageServers);
}

static Future<Void> watchSettings(ClusterControllerData* self) {
	return crustaceanKeepVigil(self, CrustaceanVigilDuty::Settings);
}

static Future<Void> watchGranules(ClusterControllerData* self) {
	return crustaceanKeepVigil(self, CrustaceanVigilDuty::Granules);
}

static Future<Void> watchRestores(ClusterControllerData* self) {
	return crustaceanKeepVigil(self, CrustaceanVigilDuty::Restores);
}

static Future<Void> keepCensus(ClusterControllerData* self) {
	return crustaceanKeepVigil(self, CrustaceanVigilDuty::Census);
}

static Future<Void> settleIdentity(ClusterControllerData* self) {
	return crustaceanKeepVigil(self, CrustaceanVigilDuty::Identity);
}

static Future<Void> answerAppeals(ClusterControllerData* self, ClusterControllerFullInterface const& interf) {
	return crustaceanAnswerAppeals(self, interf);
}

static Future<Void> receiveAudits(ClusterControllerData* self, ClusterControllerFullInterface const& interf) {
	return crustaceanReceiveAudits(self, interf);
}

static Future<Void> openDatabase(ClusterControllerData::DBInfo* db, OpenDatabaseRequest const& req) {
	return crustaceanOpenDatabase(db, req);
}

static Future<Void> getServerInfo(ClusterControllerData::DBInfo* db, GetServerDBInfoRequest const& req) {
	return crustaceanGetServerInfo(db, req.knownServerInfoID, req.reply);
}

static Future<Void> answerEnquiries(ClusterControllerData* self, ClusterControllerFullInterface const& interf) {
	return crustaceanAnswerEnquiries(self, interf);
}

bool ClusterControllerData::transactionSystemContainsDegradedServers() {
	const ServerDBInfo& dbi = db.serverInfo->get();
	const Reference<ClusterRecoveryData> recoveryData = db.recoveryData;
	auto transactionWorkerInList = [&dbi, &recoveryData](const std::unordered_set<NetworkAddress>& serverList,
	                                                     bool skipSatellite,
	                                                     bool skipRemote) -> bool {
		for (const auto& server : serverList) {
			if (dbi.master.addresses().contains(server)) {
				return true;
			}
			auto logSystemConfig = (recoveryData.isValid() && recoveryData->logSystem.isValid())
			                           ? recoveryData->logSystem->getLogSystemConfig()
			                           : dbi.logSystemConfig;
			for (const auto& logSet : logSystemConfig.tLogs) {
				if (skipSatellite && logSet.locality == tagLocalitySatellite) {
					continue;
				}

				if (skipRemote && !logSet.isLocal) {
					continue;
				}

				if (!logSet.isLocal) {
					for (const auto& logRouter : logSet.logRouters) {
						if (logRouter.present() && logRouter.interf().addresses().contains(server)) {
							return true;
						}
					}
				} else {
					for (const auto& tlog : logSet.tLogs) {
						if (tlog.present() && tlog.interf().addresses().contains(server)) {
							return true;
						}
					}
				}
			}

			if (SERVER_KNOBS->GRAY_FAILURE_ENABLE_TLOG_RECOVERY_MONITORING && recoveryData.isValid() &&
			    recoveryData->recoveryState < RecoveryState::ACCEPTING_COMMITS) {
				for (const auto& tlog : recoveryData->primaryRecruitment.tLogs) {
					if (tlog.addresses().contains(server)) {
						return true;
					}
				}

				if (!skipSatellite) {
					for (const auto& satelliteLog : recoveryData->primaryRecruitment.satelliteTLogs) {
						if (satelliteLog.addresses().contains(server)) {
							return true;
						}
					}
				}
			}

			for (const auto& proxy : dbi.client.grvProxies) {
				if (proxy.addresses().contains(server)) {
					return true;
				}
			}

			for (const auto& proxy : dbi.client.commitProxies) {
				if (proxy.addresses().contains(server)) {
					return true;
				}
			}

			for (const auto& resolver : dbi.resolvers) {
				if (resolver.addresses().contains(server)) {
					return true;
				}
			}
		}
		return false;
	};
	return transactionWorkerInList(degradationInfo.degradedServers, /*skipSatellite=*/true, /*skipRemote=*/true) ||
	       transactionWorkerInList(degradationInfo.disconnectedServers,
	                               /*skipSatellite=*/false,
	                               /*skipRemote=*/!SERVER_KNOBS->CC_ENABLE_REMOTE_LOG_ROUTER_MONITORING);
}

bool ClusterControllerData::remoteTransactionSystemContainsDegradedServers() {
	if (db.config.usableRegions <= 1) {
		return false;
	}

	for (const auto& excludedServer : degradationInfo.degradedServers) {
		if (addressInDbAndRemoteDc(excludedServer, db.serverInfo)) {
			return true;
		}
	}

	for (const auto& excludedServer : degradationInfo.disconnectedServers) {
		if (addressInDbAndRemoteDc(excludedServer, db.serverInfo)) {
			return true;
		}
	}

	return false;
}

#include "CrustaceanHeadquarters.h"
