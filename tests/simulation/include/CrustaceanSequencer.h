#pragma once
#include "CrustaceanCalls.h"
#include "fdbclient/VersionVector.h"
#include "fdbrpc/Stats.h"
#include "fdbserver/CoordinationInterface.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/MasterInterface.h"
#include "fdbserver/ServerDBInfo.h"

struct CrustaceanSequencer;
struct CrustaceanMaster;

struct CrustaceanSequencerPace {
	int64_t versionsPerSecond, longestStep;
	double driftFraction;
	int64_t driftLimit;
};
struct CrustaceanSequencerOptions {
	uint64_t id[2];
	CrustaceanSequencerPace pace;
	double balanceInterval;
	int64_t balanceTolerance;
	CrustaceanKey keysEnd;
};
extern "C" {
int64_t crustacean_figure_version(CrustaceanSequencerPace, int64_t current, double now, int64_t reference, int64_t step);
CrustaceanSequencer* crustacean_sequencer_create(CrustaceanMaster*, CrustaceanSequencerOptions);
void crustacean_sequencer_destroy(CrustaceanSequencer*);
uint64_t crustacean_sequencer_assign(const CrustaceanSequencer*, CrustaceanOperation* calls, CrustaceanCompletion);
uint64_t crustacean_sequencer_track(const CrustaceanSequencer*,
                                    CrustaceanOperation* reads,
                                    CrustaceanOperation* reports,
                                    CrustaceanCompletion);
uint64_t crustacean_sequencer_recover(const CrustaceanSequencer*, CrustaceanOperation* calls, CrustaceanCompletion);
uint64_t crustacean_sequencer_balance(const CrustaceanSequencer*, CrustaceanCompletion);
}

struct CrustaceanMaster : NonCopyable, ReferenceCounted<CrustaceanMaster> {
	UID dbgid;
	MasterInterface myInterface;
	std::vector<CommitProxyInterface> commitProxies;
	VersionVector ssVersionVector;
	int8_t locality;

	CounterCollection cc;
	Counter getCommitVersionRequests;
	Counter getLiveCommittedVersionRequests;
	Counter reportLiveCommittedVersionRequests;
	std::unique_ptr<LatencySample> versionVectorTagUpdates;
	Counter waitForPrevCommitRequests;
	Counter nonWaitForPrevCommitRequests;
	std::unique_ptr<LatencySample> versionVectorSizeOnCVReply;
	std::unique_ptr<LatencySample> waitForPrevLatencies;

	Future<Void> logger;
	CrustaceanSequencer* const sequencer;
	Future<Void> balancer;

	CrustaceanMaster(Reference<AsyncVar<ServerDBInfo> const> const& dbInfo,
	                 MasterInterface const& myInterface,
	                 ServerCoordinators const& coordinators,
	                 ClusterControllerFullInterface const& clusterController,
	                 Standalone<StringRef> const& dbId,
	                 PromiseStream<Future<Void>> addActor,
	                 bool forceRecovery);
	~CrustaceanMaster();

	Future<Void> provideVersions() const;
	Future<Void> serveLiveCommittedVersion();
	Future<Void> updateRecoveryData();
};

inline Future<Void> provideVersions(Reference<CrustaceanMaster> self) {
	return self->provideVersions();
}
inline Future<Void> serveLiveCommittedVersion(Reference<CrustaceanMaster> self) {
	return self->serveLiveCommittedVersion();
}
inline Future<Void> updateRecoveryData(Reference<CrustaceanMaster> self) {
	return self->updateRecoveryData();
}

inline Version figureVersion(Version current,
                             double now,
                             Version reference,
                             int64_t toAdd,
                             double maxVersionRateModifier,
                             int64_t maxVersionRateOffset) {
	return crustacean_figure_version({ SERVER_KNOBS->VERSIONS_PER_SECOND,
	                                   SERVER_KNOBS->MAX_READ_TRANSACTION_LIFE_VERSIONS,
	                                   maxVersionRateModifier,
	                                   maxVersionRateOffset },
	                                 current,
	                                 now,
	                                 reference,
	                                 toAdd);
}
