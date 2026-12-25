#include "CrustaceanPrecedence.h"
#include "fdbserver/ClusterRecovery.actor.h"
#include "CrustaceanLabels.h"

namespace {

using DataCenters = Optional<std::vector<Optional<Key>>>;
using Proposal = std::pair<bool, DataCenters>;
using ReceivePreference = void (*)(void*, const CrustaceanPreference&);
using ReceiveProposal = void (*)(void*, const CrustaceanProposal&);
using ReceiveOthers = void (*)(void*, CrustaceanReignItems<CrustaceanReignCandidate>);

ClusterControllerData& controllerOf(void* context) {
	return *static_cast<ClusterControllerData*>(context);
}

DataCenters toDataCenters(const CrustaceanPreference& preference) {
	std::vector<Optional<Key>> dataCenters;
	for (size_t i = 0; i < preference.dataCenters.count; i++) {
		dataCenters.push_back(toOptional(preference.dataCenters.first[i]));
	}
	return preference.present ? DataCenters(dataCenters) : DataCenters();
}

Proposal toProposal(const CrustaceanProposal& proposal) {
	return { proposal.controllerFirst != 0, toDataCenters(proposal.preference) };
}

CrustaceanReignCandidate toCandidate(const WorkerInfo& worker, const Optional<Key>& dataCenter, uint64_t index) {
	return { toLabel(dataCenter),
		     worker.priorityInfo.dcFitness,
		     worker.priorityInfo.processClassFitness,
		     worker.priorityInfo.isExcluded,
		     index };
}

void inform(WorkerInfo& worker, uint8_t proximity) {
	worker.priorityInfo.dcFitness = proximity;
	if (!worker.reply.isSet()) {
		worker.reply.send(RegisterWorkerReply(worker.details.processClass, worker.priorityInfo));
	}
}

CrustaceanPrecinct precinctOf(ClusterControllerData* cluster) {
	return {
		cluster,
		{ cluster->id.first(), cluster->id.second() },
		[](void* context, void* receiver, ReceivePreference receive) {
		    const DataCenters desired = controllerOf(context).desiredDcIds.get();
		    receive(receiver, { desired.present(), toLabels(desired) });
		},
		[](void* context) { return toOperation(controllerOf(context).desiredDcIds.onChange()); },
		[](void* context, void* receiver, ReceiveProposal receive) {
		    const Proposal proposal = controllerOf(context).changingDcIds.get();
		    receive(receiver, { proposal.first, { proposal.second.present(), toLabels(proposal.second) } });
		},
		[](void* context) { return toOperation(controllerOf(context).changingDcIds.onChange()); },
		[](void* context, const CrustaceanProposal& proposal) {
		    controllerOf(context).changingDcIds.set(toProposal(proposal));
		},
		[](void* context, const CrustaceanProposal& proposal) {
		    controllerOf(context).changedDcIds.set(toProposal(proposal));
		},
		[](void* context, void* receiver, ReceiveOthers receive) {
		    auto& cluster = controllerOf(context);
		    const WorkerInfo& worker = cluster.id_worker[cluster.clusterControllerProcessId];
		    const Optional<Key> dataCenter = worker.details.interf.locality.dcId();
		    receive(receiver, std::vector<CrustaceanReignCandidate>{ toCandidate(worker, dataCenter, 0) });
		},
		[](void* context, uint8_t proximity) {
		    auto& cluster = controllerOf(context);
		    inform(cluster.id_worker[cluster.clusterControllerProcessId], proximity);
		},
		[](void* context, void* receiver, ReceiveOthers receive) {
		    auto& cluster = controllerOf(context);
		    std::vector<Optional<Key>> dataCenters;
		    dataCenters.reserve(cluster.id_worker.size());
		    std::vector<CrustaceanReignCandidate> others;
		    uint64_t index = 0;
		    for (const auto& [process, worker] : cluster.id_worker) {
			    if (process != cluster.clusterControllerProcessId) {
				    dataCenters.push_back(worker.details.interf.locality.dcId());
				    others.push_back(toCandidate(worker, dataCenters.back(), index));
			    }
			    index++;
		    }
		    receive(receiver, others);
		},
		[](void* context, uint64_t index, uint8_t proximity) {
		    inform(std::next(controllerOf(context).id_worker.begin(), index)->second, proximity);
		},
		SERVER_KNOBS->WAIT_FOR_GOOD_RECRUITMENT_DELAY,
		SERVER_KNOBS->CC_CHANGE_DELAY,
		SERVER_KNOBS->CC_CLASS_DELAY,
	};
}

} // namespace

Future<Void> crustaceanFollowDesired(ClusterControllerData* cluster) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_follow_desired(precinctOf(cluster), completion);
	});
}

Future<Void> crustaceanFollowProposals(ClusterControllerData* cluster) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_follow_proposals(precinctOf(cluster), completion);
	});
}
