#pragma once
#include "CrustaceanChore.h"
#include "CrustaceanRelocations.h"

using CrustaceanReasonPriorities = std::map<DataMovementReason, int>;

static const CrustaceanReasonPriorities& reasonPriorities() {
	static const CrustaceanReasonPriorities priorities{
		{ DataMovementReason::INVALID, -1 },
		{ DataMovementReason::RECOVER_MOVE, SERVER_KNOBS->PRIORITY_RECOVER_MOVE },
		{ DataMovementReason::REBALANCE_UNDERUTILIZED_TEAM, SERVER_KNOBS->PRIORITY_REBALANCE_UNDERUTILIZED_TEAM },
		{ DataMovementReason::REBALANCE_OVERUTILIZED_TEAM, SERVER_KNOBS->PRIORITY_REBALANCE_OVERUTILIZED_TEAM },
		{ DataMovementReason::REBALANCE_READ_OVERUTIL_TEAM, SERVER_KNOBS->PRIORITY_REBALANCE_READ_OVERUTIL_TEAM },
		{ DataMovementReason::REBALANCE_READ_UNDERUTIL_TEAM, SERVER_KNOBS->PRIORITY_REBALANCE_READ_UNDERUTIL_TEAM },
		{ DataMovementReason::PERPETUAL_STORAGE_WIGGLE, SERVER_KNOBS->PRIORITY_PERPETUAL_STORAGE_WIGGLE },
		{ DataMovementReason::TEAM_HEALTHY, SERVER_KNOBS->PRIORITY_TEAM_HEALTHY },
		{ DataMovementReason::TEAM_CONTAINS_UNDESIRED_SERVER, SERVER_KNOBS->PRIORITY_TEAM_CONTAINS_UNDESIRED_SERVER },
		{ DataMovementReason::TEAM_REDUNDANT, SERVER_KNOBS->PRIORITY_TEAM_REDUNDANT },
		{ DataMovementReason::MERGE_SHARD, SERVER_KNOBS->PRIORITY_MERGE_SHARD },
		{ DataMovementReason::POPULATE_REGION, SERVER_KNOBS->PRIORITY_POPULATE_REGION },
		{ DataMovementReason::TEAM_UNHEALTHY, SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY },
		{ DataMovementReason::TEAM_2_LEFT, SERVER_KNOBS->PRIORITY_TEAM_2_LEFT },
		{ DataMovementReason::TEAM_1_LEFT, SERVER_KNOBS->PRIORITY_TEAM_1_LEFT },
		{ DataMovementReason::TEAM_FAILED, SERVER_KNOBS->PRIORITY_TEAM_FAILED },
		{ DataMovementReason::TEAM_0_LEFT, SERVER_KNOBS->PRIORITY_TEAM_0_LEFT },
		{ DataMovementReason::SPLIT_SHARD, SERVER_KNOBS->PRIORITY_SPLIT_SHARD },
		{ DataMovementReason::ENFORCE_MOVE_OUT_OF_PHYSICAL_SHARD,
		  SERVER_KNOBS->PRIORITY_ENFORCE_MOVE_OUT_OF_PHYSICAL_SHARD },
		{ DataMovementReason::REBALANCE_STORAGE_QUEUE, SERVER_KNOBS->PRIORITY_REBALANCE_STORAGE_QUEUE },
	};
	return priorities;
}

static std::map<int, DataMovementReason> priorityReasons() {
	std::map<int, DataMovementReason> reasons;
	for (const auto& [reason, priority] : reasonPriorities()) {
		reasons[priority] = reason;
	}
	if (reasons.size() != reasonPriorities().size()) {
		TraceEvent(SevError, "DuplicateDataMovementPriority").log();
		ASSERT(false);
	}
	return reasons;
}

int dataMovementPriority(DataMovementReason reason) {
	return reasonPriorities().at(reason);
}
DataMovementReason priorityToDataMovementReason(int priority) {
	static const std::map<int, DataMovementReason> reasons = priorityReasons();
	return reasons.at(priority);
}

RelocateData::RelocateData()
  : priority(-1), boundaryPriority(-1), healthPriority(-1), reason(RelocateReason::OTHER), startTime(-1),
    dataMoveId(anonymousShardId), workFactor(0), wantsNewServers(false), cancellable(false),
    interval("QueuedRelocation") {}

DDQueue::DDQueue(DDQueueInitParams const& params)
  : IDDRelocationQueue(), distributorId(params.id), lock(params.lock), cx(params.db->context()),
    txnProcessor(params.db), teamCollections(params.teamCollections),
    shardsAffectedByTeamFailure(params.shardsAffectedByTeamFailure),
    physicalShardCollection(params.physicalShardCollection), getAverageShardBytes(params.getAverageShardBytes),
    startMoveKeysParallelismLock(SERVER_KNOBS->DD_MOVE_KEYS_PARALLELISM),
    finishMoveKeysParallelismLock(SERVER_KNOBS->DD_MOVE_KEYS_PARALLELISM),
    cleanUpDataMoveParallelismLock(SERVER_KNOBS->DD_MOVE_KEYS_PARALLELISM),
    fetchSourceLock(new FlowLock(SERVER_KNOBS->DD_FETCH_SOURCE_PARALLELISM)), activeRelocations(0),
    queuedRelocations(0), bytesWritten(0), teamSize(params.teamSize), singleRegionTeamSize(params.singleRegionTeamSize),
    output(params.relocationProducer), input(params.relocationConsumer), getShardMetrics(params.getShardMetrics),
    getTopKMetrics(params.getTopKMetrics), lastInterval(0), suppressIntervals(0),
    rawProcessingUnhealthy(new AsyncVar<bool>(false)), rawProcessingWiggle(new AsyncVar<bool>(false)),
    unhealthyRelocations(0), movedKeyServersEventHolder(makeReference<EventCacheHolder>("MovedKeyServers")),
    moveReusePhysicalShard(0), moveCreateNewPhysicalShard(0),
    retryFindDstReasonCount(static_cast<int>(RetryFindDstReason::NumberOfTypes), 0),
    moveBytesRate(SERVER_KNOBS->DD_TRACE_MOVE_BYTES_AVERAGE_INTERVAL) {}

int DDQueue::getUnhealthyRelocationCount() const {
	return unhealthyRelocations;
}
Future<Void> DDQueue::periodicalRefreshCounter() {
	return recurring(
	    [this]() {
		    serverCounter.traceAll(distributorId);
		    serverCounter.clear();
	    },
	    SERVER_KNOBS->DD_QUEUE_COUNTER_REFRESH_INTERVAL);
}

class CrustaceanRelocationSupply final : public CrustaceanChore {
public:
	enum Call : size_t { Order, Inquiry, Calls };

	CrustaceanRelocationSupply(const CrustaceanRelocations* relocations,
	                           FutureStream<RelocateShard> orders,
	                           FutureStream<Promise<int>> inquiries)
	  : relocations(relocations), orders(orders), inquiries(inquiries) {}

	CrustaceanOperation* listen(size_t call) override {
		switch (Call(call)) {
		case Order:
			return new CrustaceanIncoming<RelocateShard>(orders, order);
		case Inquiry:
			return new CrustaceanIncoming<Promise<int>>(inquiries, inquiry);
		case Calls:
			break;
		}
		UNREACHABLE();
	}

	bool answer(size_t call) override {
		switch (Call(call)) {
		case Order:
			crustaceanOrder(relocations, std::exchange(order, Optional<RelocateShard>()).get());
			break;
		case Inquiry:
			crustacean_relocations_inquire(
			    relocations, new Promise<int>(std::exchange(inquiry, Optional<Promise<int>>()).get()));
			break;
		case Calls:
			UNREACHABLE();
		}
		return true;
	}

private:
	const CrustaceanRelocations* const relocations;
	const FutureStream<RelocateShard> orders;
	const FutureStream<Promise<int>> inquiries;
	Optional<RelocateShard> order;
	Optional<Promise<int>> inquiry;
};

Future<Void> DDQueue::run(Reference<DDQueue> self,
                          Reference<AsyncVar<bool>> processingUnhealthy,
                          Reference<AsyncVar<bool>> processingWiggle,
                          FutureStream<Promise<int>> getUnhealthyRelocationCount,
                          const DDEnabledState* ddEnabledState) {
	const CrustaceanTuning tuning = crustaceanTuning(self->teamSize, self->singleRegionTeamSize);
	const auto dispatch = new CrustaceanDispatch{ self.getPtr(), ddEnabledState, processingUnhealthy, processingWiggle };
	const auto relocations = crustacean_relocations_open(
	    dispatch, &tuning, self->teamCollections.size(), toCrustacean(self->distributorId));
	self->inFlightActors.insert(allKeys, CrustaceanActor<Void>::run([=](CrustaceanCompletion completion) {
		                            return crustacean_relocations_guard(relocations, completion);
	                            }));
	const Future<Void> supply =
	    crustaceanServe(new CrustaceanRelocationSupply(relocations, self->input, getUnhealthyRelocationCount),
	                    CrustaceanRelocationSupply::Calls);
	return holdWhile(self, CrustaceanActor<Void>::run([=](CrustaceanCompletion completion) {
		                 return crustacean_relocations_run(relocations, toOperation(supply), completion);
	                 }));
}
