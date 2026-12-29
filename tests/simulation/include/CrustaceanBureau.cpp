#include "CrustaceanBytes.h"
#include "CrustaceanCoordination.h"
#include "CrustaceanCoordinators.h"
#include "CrustaceanFlow.h"
#include "fdbserver/ConfigNode.h"
#include "fdbserver/CoordinationInterface.h"
#include "fdbserver/OnDemandStore.h"

struct CrustaceanBureau : NonCopyable {
	CrustaceanBureau(const std::string& folder,
	                 const Reference<IClusterConnectionRecord>& record,
	                 const Reference<ConfigNode>& node,
	                 const ConfigBroadcastInterface& broadcast)
	  : id(deterministicRandom()->randomUniqueID()), leaders(g_network), generations(g_network),
	    store(folder, id, "coordination-"), record(record), configurationServer(Never()) {
		TraceEvent("CoordinationServer", id)
		    .detail("MyInterfaceAddr", generations.read.getEndpoint().getPrimaryAddress())
		    .detail("Folder", folder)
		    .detail("ConfigNodeValid", node.isValid());
		if (node.isValid()) {
			transactions.setupWellKnownEndpoints();
			followers.setupWellKnownEndpoints();
			configurationServer = brokenPromiseToNever(node->serve(broadcast, transactions, followers));
		}
	}

	const UID id;
	LeaderElectionRegInterface leaders;
	GenerationRegInterface generations;
	OnDemandStore store;
	const Reference<IClusterConnectionRecord> record;
	ConfigTransactionInterface transactions;
	ConfigFollowerInterface followers;
	Future<Void> configurationServer;
};

extern "C" {
uint64_t crustacean_bureau_coordinate(CrustaceanBureau*, CrustaceanCompletion);
CrustaceanOutcome crustacean_bureau_coordinators_within(CrustaceanKey folder, CrustaceanCollector<CrustaceanKey> found);

void crustacean_bureau_drop(CrustaceanBureau* bureau) {
	delete bureau;
}
CrustaceanOperation* crustacean_bureau_work(CrustaceanBureau* bureau) {
	return awaited(guarded([&]() -> Future<Void> {
		return crustaceanRegistry(bureau->generations, &bureau->store) ||
		       crustaceanChamber(bureau->leaders, &bureau->store, bureau->id, bureau->record) ||
		       bureau->store.getError() || bureau->configurationServer;
	}));
}
void crustacean_bureau_report_failure(CrustaceanBureau* bureau, CrustaceanOutcome fault) {
	TraceEvent("CoordinationServerError", bureau->id).errorUnsuppressed(toError(fault));
}
}

Future<Void> coordinationServer(std::string const& folder,
                                Reference<IClusterConnectionRecord> const& record,
                                Reference<ConfigNode> const& node,
                                ConfigBroadcastInterface const& broadcast) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_bureau_coordinate(new CrustaceanBureau(folder, record, node, broadcast), completion);
	});
}

Future<Void> coordChangeClusterKey(std::string folder, KeyRef newKey, KeyRef oldKey) {
	TraceEvent(SevInfo, "CoordChangeClusterKey")
	    .detail("DataFolder", folder)
	    .detail("NewClusterKey", newKey)
	    .detail("OldClusterKey", oldKey);
	std::vector<std::string> coordinators;
	demand(crustacean_bureau_coordinators_within(
	    toCrustacean(folder), { &coordinators, [](void* found, CrustaceanKey folder) {
		                           static_cast<std::vector<std::string>*>(found)->push_back(toRef(folder).toString());
	                           } }));
	std::vector<Future<Void>> renamings;
	for (const std::string& coordinator : coordinators) {
		auto store =
		    std::make_shared<OnDemandStore>(coordinator, deterministicRandom()->randomUniqueID(), "coordination-");
		renamings.push_back(holdWhile(store, crustaceanRename(store.get(), oldKey, newKey)));
	}
	return waitForAll(renamings);
}
