#include "CrustaceanFlow.h"
#include "CrustaceanIncoming.h"
#include "CrustaceanPlacement.h"
#include "fdbserver/TagPartitionedLogSystem.actor.h"
#include "fdbserver/WaitFailure.h"
#include "flow/genericactors.actor.h"

using CrustaceanLogWatchHandle = Reference<AsyncVar<OptionalInterface<TLogInterface>>>;
using CrustaceanLogWatchBackup = Reference<AsyncVar<OptionalInterface<BackupInterface>>>;

struct CrustaceanLogWatchState {
	uint64_t id[2];
	int32_t present;
};
struct CrustaceanLogWatchId {
	uint64_t id[2];
};
struct CrustaceanLogWatchLock {
	UID id;
	CrustaceanLogWatchHandle log;
	Optional<Reference<IdToInterf>> known;
};
struct CrustaceanLogWatchPopped {
	CrustaceanLogWatchHandle log;
	Tag tag;
};
struct CrustaceanLogWatchPoppedPlace {
	size_t generation;
	CrustaceanLogWatchPopped* popped;
};
struct CrustaceanLogWatchAssembly {
	Reference<LogSet> logs;
	Optional<UID> debugID;
};
struct CrustaceanLogWatchReunion {
	~CrustaceanLogWatchReunion() {
		for (auto& [id, reply] : replies) {
			reply.send(TLogRejoinReply{ true });
		}
	}

	std::vector<std::pair<CrustaceanLogWatchHandle, Reference<IReplicationPolicy>>> members;
	FutureStream<TLogRejoinRequest> requests;
	std::map<UID, ReplyPromise<TLogRejoinReply>> replies{};
	Optional<TLogRejoinRequest> joiner{};
};
struct CrustaceanLogWatchLaggards {
	std::vector<CrustaceanLogWatchHandle> logs;
	Reference<AsyncVar<Version>> recovered;
};
struct CrustaceanLogWatchTracked {
	CrustaceanLogWatchHandle log;
	Reference<AsyncVar<bool>> failed;
};
struct CrustaceanLogWatchSurvey {
	struct Post {
		CrustaceanLogWatchHandle log{};
		CrustaceanLogWatchBackup backup{};
	};
	std::vector<Post> posts;
};
struct CrustaceanLogWatchPush {
	Reference<ConnectionResetInfo> connection;
	NetworkAddress peer;
	Reference<Histogram> histogram{};
	Future<TLogCommitReply> reply{};
};
struct CrustaceanLogWatchPushed {
	Future<Void> written;
	std::vector<Future<TLogCommitReply>> replies;
};
struct CrustaceanLogWatchPost {
	int32_t backup, present;
};
struct CrustaceanLogWatchTally {
	int32_t slow, fast;
};
struct CrustaceanLogWatchVersionAt {
	uint16_t place;
	Version version;
};
struct CrustaceanLogWatchTolerance {
	double longestLatency, pauseBetweenResets, sampling, slowReplies, slowRatio;
};

static uint64_t encode(const TLogLockResult& result) {
	return reinterpret_cast<uint64_t>(new TLogLockResult(result));
}

namespace {

struct LockDecoder {
	static TLogLockResult decode(uint64_t value) {
		return *std::unique_ptr<TLogLockResult>(reinterpret_cast<TLogLockResult*>(value));
	}
};
struct CommitDecoder {
	static TLogCommitReply decode(uint64_t version) { return TLogCommitReply(Version(version)); }
};

CrustaceanLogWatchTolerance tolerance() {
	return { SERVER_KNOBS->PUSH_MAX_LATENCY,
		     SERVER_KNOBS->PUSH_RESET_INTERVAL,
		     SERVER_KNOBS->PUSH_STATS_INTERVAL,
		     SERVER_KNOBS->PUSH_STATS_SLOW_AMOUNT,
		     SERVER_KNOBS->PUSH_STATS_SLOW_RATIO };
}

template <class Interface>
Future<Void> loss(const Interface& interface, double timeout) {
	return waitFailureClient(
	    interface.waitFailure, timeout, -timeout / SERVER_KNOBS->SECONDS_BEFORE_NO_FAILURE_DELAY, true);
}

template <class T>
Future<T> reached(const Future<ErrorOr<T>>& reply) {
	return transformErrors(throwErrorOr(reply), cluster_recovery_failed());
}

} // namespace

extern "C" {
uint64_t crustacean_logwatch_lock(CrustaceanLogWatchLock*, uint64_t first, uint64_t second, CrustaceanCompletion);
uint64_t crustacean_logwatch_popped(const CrustaceanLogWatchPoppedPlace*,
                                    size_t count,
                                    double longestWait,
                                    uint64_t first,
                                    uint64_t second,
                                    CrustaceanCompletion);
uint64_t crustacean_logwatch_confirm(CrustaceanLogWatchAssembly*,
                                     int32_t replication,
                                     int32_t antiQuorum,
                                     CrustaceanCompletion);
uint64_t crustacean_logwatch_reunite(CrustaceanLogWatchReunion*,
                                     double patience,
                                     uint64_t first,
                                     uint64_t second,
                                     CrustaceanCompletion);
uint64_t crustacean_logwatch_track_recovery(CrustaceanLogWatchLaggards*, CrustaceanCompletion);
uint64_t crustacean_logwatch_track_failure(CrustaceanLogWatchTracked*, CrustaceanCompletion);
uint64_t crustacean_logwatch_report_loss(const TagPartitionedLogSystem*, CrustaceanCompletion);
uint64_t crustacean_logwatch_measure(CrustaceanLogWatchPush*, CrustaceanLogWatchTolerance, CrustaceanCompletion);
uint64_t crustacean_logwatch_sample(CrustaceanLogWatchPush*, CrustaceanLogWatchTolerance, CrustaceanCompletion);
uint64_t crustacean_logwatch_conclude(CrustaceanLogWatchPushed*, CrustaceanCompletion);
void crustacean_logwatch_parcels(CrustaceanItems<size_t> servers,
                                 Version previous,
                                 const CrustaceanItems<CrustaceanLogWatchVersionAt>* chosen,
                                 void* context,
                                 void (*visit)(void* context, int32_t sent, Version previous, CrustaceanItems<uint16_t>));

void crustacean_logwatch_lock_close(CrustaceanLogWatchLock* lock) {
	delete lock;
}
CrustaceanLogWatchState crustacean_logwatch_lock_state(CrustaceanLogWatchLock* lock) {
	const auto& log = lock->log->get();
	return { { log.id().first(), log.id().second() }, log.present() };
}
CrustaceanOperation* crustacean_logwatch_lock_ask(CrustaceanLogWatchLock* lock) {
	const auto& log = lock->log->get();
	return toOperation(log.present() ? brokenPromiseToNever(log.interf().lock.getReply<TLogLockResult>())
	                                 : Future<TLogLockResult>(Never()));
}
CrustaceanOperation* crustacean_logwatch_lock_change(CrustaceanLogWatchLock* lock) {
	return toOperation(lock->log->onChange());
}
Version crustacean_logwatch_lock_end(const TLogLockResult* result) {
	return result->end;
}
void crustacean_logwatch_lock_record(CrustaceanLogWatchLock* lock, const TLogLockResult* result) {
	if (lock->known.present()) {
		lock->known.get()->lockInterf[result->id] = lock->log->get().interf();
	}
}
void crustacean_logwatch_lock_drop(TLogLockResult* result) {
	delete result;
}

void crustacean_logwatch_popped_close(CrustaceanLogWatchPopped* popped) {
	delete popped;
}
CrustaceanOperation* crustacean_logwatch_popped_ask(CrustaceanLogWatchPopped* popped) {
	const auto& log = popped->log->get();
	const auto reply = log.present() ? brokenPromiseToNever(log.interf().peekMessages.getReply(
	                                       TLogPeekRequest(-1, popped->tag, false, false)))
	                                 : Future<TLogPeekReply>(Never());
	return toOperation(map(reply, [](const TLogPeekReply& reply) -> int64_t {
		ASSERT(reply.popped.present());
		return reply.popped.get();
	}));
}
CrustaceanOperation* crustacean_logwatch_popped_change(CrustaceanLogWatchPopped* popped) {
	return toOperation(popped->log->onChange());
}

void crustacean_logwatch_assembly_close(CrustaceanLogWatchAssembly* assembly) {
	delete assembly;
}
size_t crustacean_logwatch_assembly_size(CrustaceanLogWatchAssembly* assembly) {
	return assembly->logs->logServers.size();
}
CrustaceanOperation* crustacean_logwatch_assembly_call(CrustaceanLogWatchAssembly* assembly, size_t member) {
	const auto& log = assembly->logs->logServers[member]->get();
	return log.present() ? toOperation(brokenPromiseToNever(log.interf().confirmRunning.getReply(
	                           TLogConfirmRunningRequest(assembly->debugID), TaskPriority::TLogConfirmRunningReply)))
	                     : nullptr;
}
CrustaceanPlacement* crustacean_logwatch_assembly_placement(CrustaceanLogWatchAssembly* assembly) {
	return CrustaceanLogServers::of(*assembly->logs);
}

void crustacean_logwatch_reunion_close(CrustaceanLogWatchReunion* reunion) {
	delete reunion;
}
void crustacean_logwatch_reunion_members(CrustaceanLogWatchReunion* reunion, CrustaceanCollector<CrustaceanLogWatchId> collect) {
	for (const auto& [log, policy] : reunion->members) {
		collect({ { log->get().id().first(), log->get().id().second() } });
	}
}
CrustaceanOperation* crustacean_logwatch_reunion_arrival(CrustaceanLogWatchReunion* reunion) {
	return new CrustaceanIncoming<TLogRejoinRequest>(reunion->requests, reunion->joiner);
}
CrustaceanLogWatchId crustacean_logwatch_reunion_joiner(CrustaceanLogWatchReunion* reunion) {
	const UID id = reunion->joiner.get().myInterface.id();
	return { { id.first(), id.second() } };
}
Standalone<StringRef>* crustacean_logwatch_reunion_address(CrustaceanLogWatchReunion* reunion) {
	const auto& joiner = reunion->joiner.get().myInterface;
	return new Standalone<StringRef>(StringRef(joiner.commit.getEndpoint().getPrimaryAddress().toString()));
}
void crustacean_logwatch_reunion_welcome(CrustaceanLogWatchReunion* reunion, size_t place) {
	const TLogRejoinRequest request = reunion->joiner.get();
	reunion->joiner = Optional<TLogRejoinRequest>();
	const auto& [log, policy] = reunion->members[place];
	const TLogInterface& joiner = request.myInterface;
	if (!log->get().present() || joiner.commit.getEndpoint() != log->get().interf().commit.getEndpoint()) {
		TLogInterface member = joiner;
		filterLocalityDataForPolicyDcAndProcess(policy, &member.filteredLocality);
		log->setUnconditional(OptionalInterface<TLogInterface>(member));
	}
	reunion->replies[joiner.id()].send(TLogRejoinReply{ false });
	reunion->replies[joiner.id()] = request.reply;
}
void crustacean_logwatch_reunion_turn_away(CrustaceanLogWatchReunion* reunion) {
	const TLogRejoinRequest request = reunion->joiner.get();
	reunion->joiner = Optional<TLogRejoinRequest>();
	request.reply.send(true);
}

void crustacean_logwatch_laggards_close(CrustaceanLogWatchLaggards* laggards) {
	delete laggards;
}
void crustacean_logwatch_laggards_ids(CrustaceanLogWatchLaggards* laggards, CrustaceanCollector<CrustaceanLogWatchId> collect) {
	for (const auto& log : laggards->logs) {
		collect({ { log->get().id().first(), log->get().id().second() } });
	}
}
Version crustacean_logwatch_laggards_recovered(CrustaceanLogWatchLaggards* laggards) {
	return laggards->recovered->get();
}
TrackTLogRecoveryRequest* crustacean_logwatch_round_open(Version recovered) {
	return new TrackTLogRecoveryRequest(recovered);
}
void crustacean_logwatch_round_close(TrackTLogRecoveryRequest* round) {
	delete round;
}
CrustaceanOperation* crustacean_logwatch_laggards_ask(CrustaceanLogWatchLaggards* laggards,
                                                      const TrackTLogRecoveryRequest* round,
                                                      size_t server) {
	const auto reply = laggards->logs[server]->get().interf().trackRecovery.getReplyUnlessFailedFor(
	    *round, SERVER_KNOBS->TLOG_TIMEOUT, SERVER_KNOBS->MASTER_FAILURE_SLOPE_DURING_RECOVERY);
	return toOperation(map(reached(reply), [](const TrackTLogRecoveryReply& reply) -> int64_t {
		return reply.oldestUnrecoveredStartVersion;
	}));
}
void crustacean_logwatch_laggards_publish(CrustaceanLogWatchLaggards* laggards, Version recovered) {
	laggards->recovered->set(recovered);
}

void crustacean_logwatch_tracked_close(CrustaceanLogWatchTracked* tracked) {
	delete tracked;
}
int32_t crustacean_logwatch_tracked_present(CrustaceanLogWatchTracked* tracked) {
	return tracked->log->get().present();
}
CrustaceanOperation* crustacean_logwatch_tracked_track(CrustaceanLogWatchTracked* tracked) {
	return toOperation(waitFailureTracker(tracked->log->get().interf().waitFailure, tracked->failed));
}
void crustacean_logwatch_tracked_give_up(CrustaceanLogWatchTracked* tracked) {
	tracked->failed->set(true);
}
CrustaceanOperation* crustacean_logwatch_tracked_change(CrustaceanLogWatchTracked* tracked) {
	return toOperation(tracked->log->onChange());
}

CrustaceanLogWatchSurvey* crustacean_logwatch_survey_open(const TagPartitionedLogSystem* system,
                                                     CrustaceanCollector<CrustaceanLogWatchPost> collect) {
	auto survey = std::make_unique<CrustaceanLogWatchSurvey>();
	const auto station = [&](const auto& handle, int32_t backup, CrustaceanLogWatchSurvey::Post post) {
		survey->posts.push_back(post);
		collect({ backup, handle->get().present() });
	};
	const auto logs = [&](const std::vector<CrustaceanLogWatchHandle>& handles) {
		for (const auto& handle : handles) {
			station(handle, false, { .log = handle });
		}
	};
	const auto backups = [&](const LogSet& set) {
		for (const auto& handle : set.backupWorkers) {
			station(handle, true, { .backup = handle });
		}
	};
	for (const auto& set : system->tLogs) {
		logs(set->logServers);
		logs(set->logRouters);
		backups(*set);
	}
	if (!system->recoveryCompleteWrittenToCoreState.get()) {
		for (const auto& old : system->oldLogData) {
			for (const auto& set : old.tLogs) {
				logs(set->logRouters);
			}
			backups(*old.tLogs[0]);
		}
	}
	return survey.release();
}
void crustacean_logwatch_survey_close(CrustaceanLogWatchSurvey* survey) {
	delete survey;
}
CrustaceanOperation* crustacean_logwatch_survey_loss(CrustaceanLogWatchSurvey* survey, size_t place) {
	const auto& post = survey->posts[place];
	return toOperation(post.log ? loss(post.log->get().interf(), SERVER_KNOBS->TLOG_TIMEOUT)
	                            : loss(post.backup->get().interf(), SERVER_KNOBS->BACKUP_TIMEOUT));
}
CrustaceanOperation* crustacean_logwatch_survey_occupation(CrustaceanLogWatchSurvey* survey, size_t place) {
	const auto& post = survey->posts[place];
	return toOperation(post.log ? post.log->onChange() : post.backup->onChange());
}
CrustaceanOperation* crustacean_logwatch_remote_recovery(const TagPartitionedLogSystem* system) {
	const Future<Void>& remote = system->remoteRecovery;
	return system->hasRemoteServers && (!remote.isReady() || remote.isError()) ? toOperation(remote) : nullptr;
}
CrustaceanOperation* crustacean_logwatch_recovery_written(const TagPartitionedLogSystem* system) {
	return toOperation(system->recoveryCompleteWrittenToCoreState.onChange());
}
CrustaceanOperation* crustacean_logwatch_backup_change(const TagPartitionedLogSystem* system) {
	return toOperation(system->backupWorkerChanged.onTrigger());
}

void crustacean_logwatch_push_close(CrustaceanLogWatchPush* push) {
	delete push;
}
CrustaceanOperation* crustacean_logwatch_push_acknowledgement(CrustaceanLogWatchPush* push) {
	return toOperation(map(push->reply, [](const TLogCommitReply& reply) -> int64_t { return reply.version; }));
}
double crustacean_logwatch_push_last_reset(CrustaceanLogWatchPush* push) {
	return push->connection->lastReset;
}
void crustacean_logwatch_push_sample_connection(CrustaceanLogWatchPush* push) {
	auto& connection = push->connection;
	if (connection->resetCheck.isReady()) {
		connection->resetCheck = TagPartitionedLogSystem::pushResetChecker(connection, push->peer);
	}
}
void crustacean_logwatch_push_count(CrustaceanLogWatchPush* push, int32_t slow) {
	(slow ? push->connection->slowReplies : push->connection->fastReplies)++;
}
void crustacean_logwatch_push_clear(CrustaceanLogWatchPush* push) {
	push->connection->slowReplies = 0;
	push->connection->fastReplies = 0;
}
CrustaceanLogWatchTally crustacean_logwatch_push_tally(CrustaceanLogWatchPush* push) {
	return { push->connection->slowReplies, push->connection->fastReplies };
}
Standalone<StringRef>* crustacean_logwatch_push_peer(CrustaceanLogWatchPush* push) {
	return new Standalone<StringRef>(StringRef(push->peer.toString()));
}
void crustacean_logwatch_push_reset(CrustaceanLogWatchPush* push) {
	FlowTransport::transport().resetConnection(push->peer);
	push->connection->lastReset = now();
}
void crustacean_logwatch_push_sample(CrustaceanLogWatchPush* push, double seconds) {
	push->histogram->sampleSeconds(seconds);
}

void crustacean_logwatch_pushed_close(CrustaceanLogWatchPushed* pushed) {
	delete pushed;
}
CrustaceanOperation* crustacean_logwatch_pushed_written(CrustaceanLogWatchPushed* pushed) {
	return toOperation(pushed->written);
}
Version crustacean_logwatch_pushed_earliest(CrustaceanLogWatchPushed* pushed) {
	Version earliest = std::numeric_limits<Version>::max();
	for (const auto& reply : pushed->replies) {
		earliest = reply.isReady() && !reply.isError() ? std::min(earliest, reply.get().version) : earliest;
	}
	return earliest;
}
}

using System = TagPartitionedLogSystem;

Future<TLogLockResult> System::lockTLog(UID const& id,
                                        CrustaceanLogWatchHandle const& log,
                                        Optional<Reference<IdToInterf>> const& known) {
	return CrustaceanActor<TLogLockResult, LockDecoder>::run([&](CrustaceanCompletion completion) {
		return crustacean_logwatch_lock(new CrustaceanLogWatchLock{ id, log, known }, id.first(), id.second(), completion);
	});
}

Future<Version> System::getPoppedTxs(System* const& self) {
	std::vector<CrustaceanLogWatchPoppedPlace> places;
	size_t generation = 0;
	const auto enlist = [&](const std::vector<Reference<LogSet>>& sets) {
		for (const auto& set : sets) {
			for (const auto& log : set->logServers) {
				const Tag tag = sets[0]->tLogVersion < TLogVersion::V4 ? txsTag : Tag(tagLocalityTxs, 0);
				places.push_back({ generation, new CrustaceanLogWatchPopped{ log, tag } });
			}
		}
		generation++;
	};
	enlist(self->tLogs);
	for (const auto& old : self->oldLogData) {
		enlist(old.tLogs);
	}
	return CrustaceanActor<Version>::run([&](CrustaceanCompletion completion) {
		return crustacean_logwatch_popped(places.data(),
		                                  places.size(),
		                                  SERVER_KNOBS->TXS_POPPED_MAX_DELAY,
		                                  self->dbgid.first(),
		                                  self->dbgid.second(),
		                                  completion);
	});
}

Future<Void> System::confirmEpochLive_internal(Reference<LogSet> const& logs, Optional<UID> const& debugID) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_logwatch_confirm(new CrustaceanLogWatchAssembly{ logs, debugID },
		                                   logs->tLogReplicationFactor,
		                                   logs->tLogWriteAntiQuorum,
		                                   completion);
	});
}

Future<Void> System::trackRejoins(
    UID const& id,
    std::vector<std::pair<CrustaceanLogWatchHandle, Reference<IReplicationPolicy>>> const& members,
    FutureStream<TLogRejoinRequest> const& requests) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_logwatch_reunite(new CrustaceanLogWatchReunion{ members, requests },
		                                   SERVER_KNOBS->TLOG_SLOW_REJOIN_WARN_TIMEOUT_SECS,
		                                   id.first(),
		                                   id.second(),
		                                   completion);
	});
}

Future<Void> System::trackTLogRecoveryActor(std::vector<CrustaceanLogWatchHandle> const& logs,
                                            Reference<AsyncVar<Version>> const& recovered) {
	return !SERVER_KNOBS->TRACK_TLOG_RECOVERY
	           ? Never()
	           : CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		             return crustacean_logwatch_track_recovery(new CrustaceanLogWatchLaggards{ logs, recovered }, completion);
	             });
}

Future<Void> System::monitorLog(CrustaceanLogWatchHandle const& log, Reference<AsyncVar<bool>> const& failed) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_logwatch_track_failure(new CrustaceanLogWatchTracked{ log, failed }, completion);
	});
}

Future<Void> System::onError_internal(System const* const& self) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_logwatch_report_loss(self, completion); });
}

Future<Void> System::pushResetChecker(Reference<ConnectionResetInfo> const& connection, NetworkAddress const& peer) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_logwatch_sample(new CrustaceanLogWatchPush{ connection, peer }, tolerance(), completion);
	});
}

Future<TLogCommitReply> System::recordPushMetrics(Reference<ConnectionResetInfo> const& connection,
                                                  Reference<Histogram> const& histogram,
                                                  NetworkAddress const& peer,
                                                  Future<TLogCommitReply> const& reply) {
	return CrustaceanActor<TLogCommitReply, CommitDecoder>::run([&](CrustaceanCompletion completion) {
		return crustacean_logwatch_measure(
		    new CrustaceanLogWatchPush{ connection, peer, histogram, reply }, tolerance(), completion);
	});
}

namespace {

struct Parcel {
	bool sent;
	Version previous;
	std::vector<uint16_t> places;
};

std::vector<Parcel> parcelsFor(const std::vector<Reference<LogSet>>& sets,
                               Version previous,
                               const Optional<std::unordered_map<uint16_t, Version>>& chosen) {
	std::vector<size_t> servers;
	for (const auto& set : sets) {
		servers.push_back(set->logServers.size());
	}
	std::vector<CrustaceanLogWatchVersionAt> versions;
	if (chosen.present()) {
		for (const auto& [place, version] : chosen.get()) {
			versions.push_back({ place, version });
		}
	}
	const CrustaceanItems<CrustaceanLogWatchVersionAt> view{ versions.data(), versions.size() };
	std::vector<Parcel> parcels;
	crustacean_logwatch_parcels(
	    { servers.data(), servers.size() },
	    previous,
	    SERVER_KNOBS->ENABLE_VERSION_VECTOR_TLOG_UNICAST ? &view : nullptr,
	    &parcels,
	    [](void* context, int32_t sent, Version previous, CrustaceanItems<uint16_t> places) {
		    static_cast<std::vector<Parcel>*>(context)->push_back(
		        { sent != 0, previous, std::vector<uint16_t>(places.first, places.first + places.count) });
	    });
	return parcels;
}

void prepareMeasuring(LogSet& set) {
	while (set.connectionResetTrackers.size() < set.logServers.size()) {
		set.connectionResetTrackers.push_back(makeReference<ConnectionResetInfo>());
	}
	if (set.tlogPushDistTrackers.empty()) {
		for (const auto& log : set.logServers) {
			const auto& interface = log->get().interf();
			set.tlogPushDistTrackers.push_back(Histogram::getHistogram(
			    "ToTlog_" + interface.uniqueID.toString(), interface.address().toString(), Histogram::Unit::milliseconds));
		}
	}
}

} // namespace

Future<Version> System::push(Version prevVersion,
                             Version version,
                             Version knownCommittedVersion,
                             Version minKnownCommittedVersion,
                             LogPushData& data,
                             SpanContext const& spanContext,
                             Optional<UID> debugID,
                             Optional<std::unordered_map<uint16_t, Version>> tpcvMap) {
	Span span("TPLS:push"_loc, spanContext);
	std::vector<Reference<LogSet>> sets;
	std::copy_if(tLogs.begin(), tLogs.end(), std::back_inserter(sets), [](const Reference<LogSet>& set) {
		return set->isLocal && !set->logServers.empty();
	});
	std::vector<Parcel> parcels = parcelsFor(sets, prevVersion, tpcvMap);
	auto pushed = std::make_unique<CrustaceanLogWatchPushed>();
	std::vector<Future<Void>> quorums;
	size_t location = 0;
	for (const auto& set : sets) {
		prepareMeasuring(*set);
		std::vector<Future<Void>> commits;
		for (size_t server = 0; server < set->logServers.size(); server++, location++) {
			const Standalone<StringRef> messages = data.getMessages(location);
			data.recordEmptyMessage(location, messages);
			Parcel& parcel = parcels[location];
			if (parcel.sent) {
				const TLogInterface& log = set->logServers[server]->get().interf();
				const TLogCommitRequest request(spanContext,
				                                messages.arena(),
				                                parcel.previous,
				                                version,
				                                knownCommittedVersion,
				                                minKnownCommittedVersion,
				                                prevVersion,
				                                messages,
				                                parcel.places.size(),
				                                parcel.places,
				                                debugID);
				pushed->replies.push_back(recordPushMetrics(set->connectionResetTrackers[server],
				                                            set->tlogPushDistTrackers[server],
				                                            log.address(),
				                                            log.commit.getReply(request, TaskPriority::ProxyTLogCommitReply)));
				commits.push_back(success(pushed->replies.back()));
				addActor.get().send(commits.back());
			}
		}
		quorums.push_back(quorum(commits, commits.size() - set->tLogWriteAntiQuorum));
	}
	pushed->written = waitForAll(quorums);
	return CrustaceanActor<Version>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_logwatch_conclude(pushed.release(), completion); });
}
