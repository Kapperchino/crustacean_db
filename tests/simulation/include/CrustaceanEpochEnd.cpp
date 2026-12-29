#include "CrustaceanFlow.h"
#include "CrustaceanRecovery.h"
#include "fdbserver/TagPartitionedLogSystem.actor.h"
#include "flow/genericactors.actor.h"

using System = TagPartitionedLogSystem;

struct CrustaceanEpochRecovery {
	Version recoverAt, knownCommitted, knownCommittedEverywhere;
};

namespace {

using Groups = std::vector<std::tuple<int, std::vector<TLogLockResult>>>;

Version recoverVersion(const std::vector<Reference<LogSet>>& sets,
                       const Groups& groups,
                       const CrustaceanEpochRecovery& recovery) {
	std::map<UID, uint16_t> places;
	uint16_t place = 0;
	for (const auto& set : sets) {
		for (size_t server = 0; set->isLocal && server < set->logServers.size(); server++, place++) {
			const auto& log = set->logServers[server]->get();
			if (log.present()) {
				places[log.interf().id()] = place;
			}
		}
	}
	std::vector<std::vector<uint16_t>> located;
	for (const auto& [replication, results] : groups) {
		located.emplace_back();
		for (const auto& result : results) {
			const auto found = places.find(result.logId);
			ASSERT(found != places.end());
			located.back().push_back(found->second);
		}
	}
	return crustaceanRecoverable(groups, located, recovery.recoverAt, recovery.knownCommittedEverywhere, place);
}

} // namespace

struct CrustaceanEpochEnd {
	LogLockInfo lock(const Reference<LogSet>& logs) const {
		LogLockInfo locked;
		locked.logSet = logs;
		for (const auto& server : logs->logServers) {
			locked.replies.push_back(System::lockTLog(id, server, interfaces));
		}
		return locked;
	}

	std::vector<Reference<AsyncVar<bool>>> watch(const LogSet& logs) {
		std::vector<Reference<AsyncVar<bool>>> failures;
		for (const auto& log : logs.logServers) {
			failures.push_back(makeReference<AsyncVar<bool>>());
			trackers.push_back(System::monitorLog(log, failures.back()));
		}
		return failures;
	}

	void survive() {
		const Optional<DBCoreState> survivor = crustaceanTakeover(id, former, locality);
		*forced = survivor.present();
		former = survivor.orDefault(former);
		for (int i = 0; i < former.tLogs.size(); i++) {
			TraceEvent("ForcedRecoveryTLogs", id)
			    .detail("I", i)
			    .detail("Log", ::describe(former.tLogs[i].tLogs))
			    .detail("Loc", former.tLogs[i].locality)
			    .detail("Txs", former.txsTags);
		}
		for (int i = 0; i < former.oldTLogData.size(); i++) {
			const auto& old = former.oldTLogData[i];
			for (int j = 0; j < old.tLogs.size(); j++) {
				TraceEvent("ForcedRecoveryTLogs", id)
				    .detail("I", i)
				    .detail("J", j)
				    .detail("Log", ::describe(old.tLogs[j].tLogs))
				    .detail("Loc", old.tLogs[j].locality)
				    .detail("Txs", old.txsTags);
			}
		}
	}

	void open() {
		for (const CoreTLogSet& set : former.tLogs) {
			logServers.push_back(makeReference<LogSet>(set));
			enlist(*logServers.back(), set.tLogPolicy);
			failed.push_back(watch(*logServers.back()));
		}
		for (const auto& old : former.oldTLogData) {
			oldLogData.emplace_back(old);
			for (const auto& logs : oldLogData.back().tLogs) {
				enlist(*logs, logs->tLogPolicy);
			}
		}
		rejoins = System::trackRejoins(id, members, requests);
		for (const auto& logs : logServers) {
			locks.push_back(lock(logs));
			locks.back().isCurrent = true;
		}
		for (const auto& extra : CrustaceanLock::extra(logServers, oldLogData)) {
			const auto& old = oldLogData[extra.generation - 1];
			TraceEvent("EpochEndLockExtra").detail("Locality", old.tLogs[extra.set]->locality);
			locks.push_back(lock(old.tLogs[extra.set]));
			locks.back().epochEnd = old.epochEnd;
		}
	}

	void enlist(const LogSet& logs, const Reference<IReplicationPolicy>& policy) {
		for (const auto& log : logs.logServers) {
			members.emplace_back(log, policy);
		}
	}

	size_t lockOlderGenerations() {
		ASSERT(locks.size() == 1);
		generations.push_back(locks[0]);
		for (const auto& old : oldLogData) {
			ASSERT(old.tLogs.size() == 1);
			generations.push_back(lock(old.tLogs[0]));
			generations.back().epochEnd = old.epochEnd;
		}
		return generations.size();
	}

	void fallBack(size_t generation) {
		logServers = oldLogData[generation - 1].tLogs;
		former.txsTags = oldLogData[generation - 1].txsTags;
		locks[0] = generations[generation];
		locks[0].isCurrent = true;
		const auto failures = watch(*logServers[0]);
		ASSERT(failed.size() == 1);
		failed[0] = failures;
		oldLogData.erase(oldLogData.begin(), oldLogData.begin() + generation);
	}

	void survey(Optional<Version> end, CrustaceanCollector<CrustaceanLocked> collect) {
		changes = std::vector<Future<Void>>();
		groups = Groups();
		for (int log = 0; log < logServers.size(); log++) {
			if (logServers[log]->isLocal) {
				const auto versions = System::getDurableVersion(id, locks[log], failed[log], end);
				if (versions.present()) {
					collect({ std::get<1>(versions.get()), std::get<0>(versions.get()) });
					groups.emplace_back(logServers[log]->tLogReplicationFactor, std::get<2>(versions.get()));
				}
				changes.push_back(System::getDurableVersionChanged(locks[log], failed[log]));
			}
		}
	}

	void found() const {
		auto logSystem = makeReference<System>(id, locality, 0);
		logSystem->logSystemType = former.logSystemType;
		logSystem->recoverAt = 0;
		logSystem->knownCommittedVersion = 0;
		logSystem->stopped = true;
		out->set(logSystem);
	}

	void compose(const CrustaceanEpochRecovery& recovery) {
		next = makeReference<System>(id, locality, former.recoveryCount);
		next->recoverAt = recovery.recoverAt;
		next->tLogs = logServers;
		next->logRouterTags = former.logRouterTags;
		next->txsTags = former.txsTags;
		next->oldLogData = oldLogData;
		next->logSystemType = former.logSystemType;
		next->rejoins = rejoins;
		next->lockResults = locks;
		next->knownCommittedVersion = recovery.knownCommitted;
		next->remoteLogsWrittenToCoreState = true;
		next->stopped = true;
		next->pseudoLocalities = former.pseudoLocalities;
	}

	Version settle(const CrustaceanEpochRecovery& recovery) {
		next->recoverAt = recoverVersion(logServers, groups, recovery);
		informed.clear();
		for (const auto& [replication, results] : groups) {
			for (const auto& result : results) {
				informed.push_back(result.id);
			}
		}
		return next->recoverAt.get();
	}

	Reference<AsyncVar<Reference<ILogSystem>>> out;
	UID id;
	DBCoreState former;
	FutureStream<TLogRejoinRequest> requests;
	LocalityData locality;
	bool* forced;
	std::vector<LogLockInfo> locks{};
	Reference<IdToInterf> interfaces = makeReference<IdToInterf>();
	std::vector<std::pair<Reference<AsyncVar<OptionalInterface<TLogInterface>>>, Reference<IReplicationPolicy>>> members{};
	std::vector<Reference<LogSet>> logServers{};
	std::vector<OldLogData> oldLogData{};
	std::vector<std::vector<Reference<AsyncVar<bool>>>> failed{};
	std::vector<Future<Void>> trackers{};
	Future<Void> rejoins{};
	std::vector<LogLockInfo> generations{};
	std::vector<Future<Void>> changes{};
	Groups groups{};
	Reference<System> next{};
	std::vector<UID> informed{};
};

extern "C" {
uint64_t crustacean_epoch_end(CrustaceanEpochEnd*, uint64_t first, uint64_t second, CrustaceanCompletion);

void crustacean_epoch_end_close(CrustaceanEpochEnd* epoch) {
	delete epoch;
}
int32_t crustacean_epoch_end_inherits(CrustaceanEpochEnd* epoch) {
	return !epoch->former.tLogs.empty();
}
void crustacean_epoch_end_found(CrustaceanEpochEnd* epoch) {
	epoch->found();
}
int32_t crustacean_epoch_end_is_forced(CrustaceanEpochEnd* epoch) {
	return *epoch->forced;
}
void crustacean_epoch_end_survive(CrustaceanEpochEnd* epoch) {
	epoch->survive();
}
void crustacean_epoch_end_open(CrustaceanEpochEnd* epoch) {
	epoch->open();
}
CrustaceanOutcome crustacean_epoch_end_lock_older(CrustaceanEpochEnd* epoch) {
	return attempted([&] { return epoch->lockOlderGenerations(); });
}
CrustaceanLocked crustacean_epoch_end_durable(CrustaceanEpochEnd* epoch, size_t generation) {
	const auto versions = System::getDurableVersion(epoch->id, epoch->generations[generation]);
	return versions.present() ? CrustaceanLocked{ std::get<1>(versions.get()), std::get<0>(versions.get()) }
	                          : CrustaceanLocked{ invalidVersion, invalidVersion };
}
CrustaceanOperation* crustacean_epoch_end_durable_change(CrustaceanEpochEnd* epoch, size_t generation) {
	return toOperation(System::getDurableVersionChanged(epoch->generations[generation]));
}
CrustaceanOutcome crustacean_epoch_end_fall_back(CrustaceanEpochEnd* epoch, size_t generation) {
	return attempted([&] { epoch->fallBack(generation); });
}
void crustacean_epoch_end_survey(CrustaceanEpochEnd* epoch, Version end, CrustaceanCollector<CrustaceanLocked> collect) {
	epoch->survey(end == invalidVersion ? Optional<Version>() : end, collect);
}
CrustaceanOperation* crustacean_epoch_end_news(CrustaceanEpochEnd* epoch) {
	return toOperation(waitForAny(epoch->changes));
}
int32_t crustacean_epoch_end_is_unicast() {
	return SERVER_KNOBS->ENABLE_VERSION_VECTOR_TLOG_UNICAST;
}
void crustacean_epoch_end_compose(CrustaceanEpochEnd* epoch, CrustaceanEpochRecovery recovery) {
	epoch->compose(recovery);
}
CrustaceanOutcome crustacean_epoch_end_settle(CrustaceanEpochEnd* epoch, CrustaceanEpochRecovery recovery) {
	return attempted([&] { return epoch->settle(recovery); });
}
size_t crustacean_epoch_end_informed(CrustaceanEpochEnd* epoch) {
	return epoch->informed.size();
}
CrustaceanOperation* crustacean_epoch_end_inform(CrustaceanEpochEnd* epoch, size_t log) {
	const auto reply = epoch->interfaces->lockInterf[epoch->informed[log]].setClusterRecoveryVersion.getReplyUnlessFailedFor(
	    setClusterRecoveryVersionRequest(epoch->next->recoverAt.get()),
	    SERVER_KNOBS->TLOG_TIMEOUT,
	    SERVER_KNOBS->MASTER_FAILURE_SLOPE_DURING_RECOVERY);
	return toOperation(success(transformErrors(throwErrorOr(reply), cluster_recovery_failed())));
}
void crustacean_epoch_end_publish(CrustaceanEpochEnd* epoch) {
	epoch->out->set(epoch->next);
}
}

Future<Void> System::epochEnd(Reference<AsyncVar<Reference<ILogSystem>>> const& out,
                              UID const& id,
                              DBCoreState const& former,
                              FutureStream<TLogRejoinRequest> const& requests,
                              LocalityData const& locality,
                              bool* const& forced) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_epoch_end(new CrustaceanEpochEnd{ out, id, former, requests, locality, forced },
		                            id.first(),
		                            id.second(),
		                            completion);
	});
}

Future<Void> System::getDurableVersionChanged(LogLockInfo const& lock,
                                              std::vector<Reference<AsyncVar<bool>>> const& failed) {
	std::vector<Future<Void>> changes;
	for (size_t server = 0; server < lock.logSet->logServers.size(); server++) {
		if (!lock.replies[server].isReady()) {
			changes.push_back(ready(lock.replies[server]));
		} else {
			changes.push_back(lock.logSet->logServers[server]->onChange());
			if (failed.size()) {
				changes.push_back(failed[server]->onChange());
			}
		}
	}
	return changes.empty() ? Future<Void>(internal_error()) : holdWhile(lock, holdWhile(failed, waitForAny(changes)));
}
