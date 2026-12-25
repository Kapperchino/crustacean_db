#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanShards.h"
#include "fdbserver/DDRelocationQueue.h"

struct CrustaceanTuning {
	int32_t urgencies[20];
	int32_t teamSize;
	int32_t regionTeamSize;
	double movesPerSource;
	double movesPerDestination;
	double wigglesPerSource;
	double mergesPerTeam;
	int32_t sourceFetches;
	int32_t balancingMoves;
	int32_t balancingAttempts;
	int32_t hotShards;
	int32_t readMovesPerSource;
	double countedServers;
	int32_t totalNeededServers;
	int32_t encodedLocations;
	int32_t physicalShards;
	int32_t physicalExperiment;
	int32_t storageQueueAware;
	int32_t preferIdleReaders;
	int32_t readSampling;
	int32_t verbose;
	int32_t countersSummarized;
	int64_t minimumShardBytes;
	int64_t windowSamples;
	int64_t emptyReadPenalty;
	double physicalMoveOdds;
	double unhealthyBestOdds;
	double redundantBestOdds;
	double healthyPenalty;
	double unhealthyPenalty;
	double criticalPenalty;
	double leastSpaceRatio;
	double overloadPause;
	double stuckPause;
	double retryPause;
	double checkupInterval;
	double metricsInterval;
	double loggingInterval;
	double countingInterval;
	double rateInterval;
	double shortestBalancingInterval;
	double longestBalancingInterval;
	double switchInterval;
	double readDifference;
	double readShardFraction;
	double leastShardReads;
	double leastCpu;
};

struct CrustaceanRelocationRestored {
	CrustaceanId mover;
	CrustaceanMoveIds sources;
	CrustaceanMoveIds primary;
	CrustaceanMoveIds remote;
	CrustaceanKey description;
};

struct CrustaceanRelocationOrder {
	CrustaceanSpan keys;
	int32_t urgency;
	int32_t abandoned;
	const CrustaceanRelocationRestored* restored;
	CrustaceanId mover;
	CrustaceanId trace;
	int32_t cause;
	int32_t motive;
};

struct CrustaceanDispatch {
	DDQueue* queue;
	const DDEnabledState* ddEnabledState;
	Reference<AsyncVar<bool>> processingUnhealthy;
	Reference<AsyncVar<bool>> processingWiggle;
};

struct CrustaceanRelocations;

extern "C" {
const CrustaceanRelocations* crustacean_relocations_open(CrustaceanDispatch*,
                                                         const CrustaceanTuning*,
                                                         size_t collections,
                                                         CrustaceanId id);
uint64_t crustacean_relocations_guard(const CrustaceanRelocations*, CrustaceanCompletion);
uint64_t crustacean_relocations_run(const CrustaceanRelocations*, CrustaceanOperation* supply, CrustaceanCompletion);
void crustacean_relocations_order(const CrustaceanRelocations*, const CrustaceanRelocationOrder*);
void crustacean_relocations_inquire(const CrustaceanRelocations*, Promise<int>*);
}

CrustaceanTuning crustaceanTuning(int teamSize, int regionTeamSize);
void crustaceanOrder(const CrustaceanRelocations*, const RelocateShard&);
