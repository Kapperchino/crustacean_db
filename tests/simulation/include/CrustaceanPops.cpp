#include "CrustaceanPops.h"
#include "fdbserver/TagPartitionedLogSystem.actor.h"

using CrustaceanLog = AsyncVar<OptionalInterface<TLogInterface>>;

extern "C" {
void crustacean_tlog_retain(void* log) {
	static_cast<CrustaceanLog*>(log)->addref();
}

void crustacean_tlog_release(void* log) {
	static_cast<CrustaceanLog*>(log)->delref();
}

CrustaceanUid crustacean_tlog_id(void* log) {
	return CrustaceanUid::from(static_cast<CrustaceanLog*>(log)->get().id());
}

CrustaceanOperation* crustacean_tlog_pop(void* log, CrustaceanTag encoded, Version upTo, Version knownCommitted) {
	auto const& server = static_cast<CrustaceanLog*>(log)->get();
	const TLogPopRequest request(upTo, knownCommitted, encoded.decoded());
	return server.present() ? toOperation(server.interf().popMessages.getReply(request, TaskPriority::TLogPop))
	                        : nullptr;
}
}

void CrustaceanPops::request(TagPartitionedLogSystem& system,
                             Tag tag,
                             Version upTo,
                             Version knownCommitted,
                             int8_t region) const {
	std::vector<CrustaceanDrain> drains;
	crustacean_pops_request(ledger,
	                        CrustaceanHistoryView(system).get(),
	                        CrustaceanTag::from(tag),
	                        upTo,
	                        knownCommitted,
	                        region,
	                        &drains,
	                        [](void* drains, CrustaceanDrain started) {
		                        static_cast<std::vector<CrustaceanDrain>*>(drains)->push_back(started);
	                        });
	for (auto const& started : drains) {
		system.popActors.add(drain(system, tag, started));
	}
}

Future<Void> CrustaceanPops::drain(TagPartitionedLogSystem const& system, Tag tag, CrustaceanDrain started) const {
	auto const& logs = started.generation ? system.oldLogData[started.generation - 1].tLogs : system.tLogs;
	auto const& workers = started.router ? logs[started.set]->logRouters : logs[started.set]->logServers;
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_pops_drain(ledger,
		                             CrustaceanUid::from(system.dbgid),
		                             workers[started.worker].getPtr(),
		                             CrustaceanTag::from(tag),
		                             started.router,
		                             started.router ? 0.0 : SERVER_KNOBS->POP_FROM_LOG_DELAY,
		                             completion);
	});
}

Version CrustaceanPops::share(Tag tag, Version upTo, std::set<int8_t> const& sharing) const {
	std::vector<int8_t> localities(sharing.begin(), sharing.end());
	return crustacean_pops_share(ledger, CrustaceanTag::from(tag), upTo, localities.data(), localities.size());
}
