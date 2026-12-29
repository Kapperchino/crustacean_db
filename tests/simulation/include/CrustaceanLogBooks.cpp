#include "CrustaceanFlow.h"
#include "CrustaceanPlacement.h"
#include "fdbserver/TagPartitionedLogSystem.actor.h"

using System = TagPartitionedLogSystem;

struct CrustaceanLogBookEra {
	LogEpoch epoch;
	Version begin, end, recoverAt;
	size_t backupWorkers;
};
struct CrustaceanLogBookMilestones {
	Version recovered, remoteRecovered;
	LogEpoch oldestBackup;
};
struct CrustaceanLogBookRecruit {
	CrustaceanUid worker;
	LogEpoch epoch;
};
struct CrustaceanLogBookPlaces {
	void* context;
	void (*place)(void* context, size_t recruit, LogEpoch epoch);
	void (*dismiss)(void* context, CrustaceanUid worker);
};

extern "C" {
CrustaceanOutcome crustacean_logbook_needed(CrustaceanLogBookMilestones, CrustaceanItems<CrustaceanLogBookEra>);
LogEpoch crustacean_logbook_muster(CrustaceanUid system,
                                   LogEpoch current,
                                   CrustaceanItems<CrustaceanLogBookRecruit>,
                                   CrustaceanItems<CrustaceanUid> dismissed,
                                   CrustaceanLogBookPlaces);
LogEpoch crustacean_logbook_oldest(LogEpoch current, CrustaceanItems<CrustaceanLogBookEra>);
CrustaceanTag crustacean_logbook_shared_tag(CrustaceanTag, int32_t popper);
}

namespace {

std::vector<CrustaceanLogBookEra> erasOf(const std::vector<OldLogData>& generations) {
	std::vector<CrustaceanLogBookEra> eras;
	for (const auto& old : generations) {
		eras.push_back({ old.epoch,
		                 old.epochBegin,
		                 old.epochEnd,
		                 old.recoverAt,
		                 old.tLogs.empty() ? 0 : old.tLogs[0]->backupWorkers.size() });
	}
	return eras;
}

struct Roll {
	void enlist(size_t recruit, LogEpoch epoch) {
		const Reference<LogSet> logs = epoch == system.epoch ? system.tLogs[0] : system.getEpochLogSet(epoch);
		ASSERT(logs.isValid());
		logs->backupWorkers.push_back(makeReference<AsyncVar<OptionalInterface<BackupInterface>>>(
		    OptionalInterface<BackupInterface>(recruits[recruit].interf)));
	}

	System& system;
	const std::vector<InitializeBackupReply>& recruits;
};

} // namespace

inline Reference<LogSet> System::getEpochLogSet(LogEpoch wanted) const {
	const auto old = std::find_if(oldLogData.begin(), oldLogData.end(), [&](const auto& old) { return old.epoch == wanted; });
	return old == oldLogData.end() ? Reference<LogSet>() : old->tLogs[0];
}

void System::purgeOldRecoveredGenerations() {
	const std::vector<CrustaceanLogBookEra> eras = erasOf(oldLogData);
	const CrustaceanOutcome needed = crustacean_logbook_needed(
	    { recoveredVersion->get(), remoteRecoveredVersion->get(), oldestBackupEpoch }, { eras.data(), eras.size() });
	demand(needed);
	oldLogData.resize(needed.value);
}

void System::setBackupWorkers(const std::vector<InitializeBackupReply>& replies) {
	ASSERT(tLogs.size() > 0);
	std::vector<CrustaceanLogBookRecruit> recruits;
	for (const auto& reply : replies) {
		recruits.push_back({ CrustaceanUid::from(reply.interf.id()), reply.backupEpoch });
	}
	std::vector<CrustaceanUid> dismissed;
	for (const UID& worker : removedBackupWorkers) {
		dismissed.push_back(CrustaceanUid::from(worker));
	}
	Roll roll{ *this, replies };
	oldestBackupEpoch = crustacean_logbook_muster(
	    CrustaceanUid::from(dbgid),
	    epoch,
	    { recruits.data(), recruits.size() },
	    { dismissed.data(), dismissed.size() },
	    { &roll,
	      [](void* context, size_t recruit, LogEpoch epoch) { static_cast<Roll*>(context)->enlist(recruit, epoch); },
	      [](void* context, CrustaceanUid worker) {
		      static_cast<Roll*>(context)->system.removedBackupWorkers.erase(UID(worker.first, worker.second));
	      } });
	backupWorkerChanged.trigger();
}

bool System::removeBackupWorker(const BackupWorkerDoneRequest& request) {
	const Reference<LogSet> logs = getEpochLogSet(request.backupEpoch);
	std::vector<Reference<AsyncVar<OptionalInterface<BackupInterface>>>> none;
	auto& workers = logs.isValid() ? logs->backupWorkers : none;
	const auto worker = std::find_if(workers.begin(), workers.end(), [&](const auto& worker) {
		return worker->get().interf().id() == request.workerUID;
	});
	const bool removed = worker != workers.end();
	if (removed) {
		workers.erase(worker);
		const std::vector<CrustaceanLogBookEra> eras = erasOf(oldLogData);
		oldestBackupEpoch = crustacean_logbook_oldest(epoch, { eras.data(), eras.size() });
		backupWorkerChanged.trigger();
	} else {
		removedBackupWorkers.insert(request.workerUID);
	}
	TraceEvent("RemoveBackupWorker", dbgid)
	    .detail("Removed", removed)
	    .detail("BackupEpoch", request.backupEpoch)
	    .detail("WorkerID", request.workerUID)
	    .detail("OldestBackupEpoch", oldestBackupEpoch);
	return removed;
}

Tag System::getPseudoPopTag(Tag tag, ProcessClass::ClassType type) const {
	const int32_t popper = type == ProcessClass::LogRouterClass ? 0 : type == ProcessClass::BackupClass ? 1 : 2;
	const Tag shared = crustacean_logbook_shared_tag(CrustaceanTag::from(tag), popper).decoded();
	ASSERT(shared == tag || pseudoLocalities.count(shared.locality) > 0);
	return shared;
}
