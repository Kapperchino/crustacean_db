#pragma once

#include "CrustaceanHeir.h"
#include "CrustaceanPull.h"
#include "fdbclient/NativeAPI.actor.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/ServerDBInfo.h"
#include "fdbserver/WorkerInterface.actor.h"
#include "flow/actorcompiler.h"

struct CrustaceanOldGeneration;

enum class CrustaceanOldRelease : int32_t { SixZero, SixTwo };

extern "C" {
CrustaceanLogHandle* crustacean_old_log_open(CrustaceanOldRelease, CrustaceanLogOptions);
size_t crustacean_old_log_remove(const CrustaceanLogHandle*, const CrustaceanGenerationHandle*);
CrustaceanAdmission crustacean_old_log_holds_pops(const CrustaceanLogHandle*, CrustaceanKey owner);
uint64_t crustacean_old_generation_pop(const CrustaceanGenerationHandle*,
                                       CrustaceanLogTag,
                                       Version to,
                                       CrustaceanCompletion);
uint64_t crustacean_old_generation_open_pops(const CrustaceanGenerationHandle*,
                                             CrustaceanKey owner,
                                             CrustaceanCompletion);
}

CrustaceanLogOptions crustaceanOldLogOptions(CrustaceanOldRelease release,
                                             UID id,
                                             IKeyValueStore* store,
                                             IDiskQueue* queue,
                                             CrustaceanFacility* facility);

class CrustaceanFlag {
public:
	explicit CrustaceanFlag(const CrustaceanSignalHandle* handle) : signal(handle) {}
	operator bool() const { return signal.isSet(); }

private:
	CrustaceanSignal signal;
};

struct CrustaceanOldServer : NonCopyable, public CrustaceanFacility {
	const CrustaceanOldRelease release;
	std::map<UID, Reference<CrustaceanOldGeneration>> id_data;
	UID dbgid;
	UID workerID;
	IKeyValueStore* persistentData;
	IDiskQueue* rawPersistentQueue;
	IDiskQueue* persistentQueue;
	Reference<AsyncVar<ServerDBInfo> const> dbInfo;
	Database cx;
	CrustaceanLogHandle* const log;
	int64_t instanceID;
	int64_t &bytesInput, &bytesDurable, &targetVolatileBytes, &overheadBytesInput, &overheadBytesDurable,
	    &activePeekStreams;
	WorkerCache<TLogInterface> tlogCache;
	PromiseStream<Future<Void>> sharedActors;
	Promise<Void> terminated;
	std::string dataFolder;
	Reference<AsyncVar<bool>> degraded;

	CrustaceanOldServer(CrustaceanOldRelease release,
	                    UID dbgid,
	                    UID workerID,
	                    IKeyValueStore* persistentData,
	                    IDiskQueue* persistentQueue,
	                    Reference<AsyncVar<ServerDBInfo> const> dbInfo,
	                    Reference<AsyncVar<bool>> degraded,
	                    std::string folder);
	~CrustaceanOldServer();

	void adopt(Future<Void> work) override { sharedActors.send(work); }

	void enroll(UID id, Reference<CrustaceanOldGeneration> generation);
	void appendToPopOrder(UID id);
	void appendToSpillOrder(UID id);
	void announce() { crustacean_log_announce(log); }
	void terminate();
	bool holdsPops(UID snapshot) const;
	size_t remove(Reference<CrustaceanOldGeneration> generation);
	void stopAll(UID recruited);
};

struct CrustaceanOldGeneration : NonCopyable, public CrustaceanStation {
	AsyncTrigger stopCommit;
	CrustaceanGenerationHandle* const generation;
	CrustaceanFlag stopped;
	bool& initialized;
	DBRecoveryCount& recoveryCount;
	Version &persistentDataVersion, &persistentDataDurableVersion;
	CrustaceanMark version, queueCommittedVersion;
	VersionMetricHandle persistentDataVersionMetric, persistentDataDurableVersionMetric, versionMetric,
	    queueCommittedVersionMetric;
	Version &knownCommittedVersion, &durableKnownCommittedVersion, &queuePoppedVersion, &minPoppedTagVersion;
	CounterCollection cc;
	Counter bytesInput, bytesDurable;
	UID logId;
	ProtocolVersion protocolVersion;
	Future<Void> removed;
	PromiseStream<Future<Void>> addActor;
	CrustaceanOldServer* tLogData;
	CrustaceanSignal recoveryComplete, committingQueue;
	Version &unrecoveredBefore, &recoveredAt;
	Reference<AsyncVar<Reference<ILogSystem>>> logSystem;
	Tag remoteTag;
	bool isPrimary;
	int logRouterTags;
	Version logRouterPoppedVersion, logRouterPopToVersion;
	int8_t& locality;
	UID recruitmentID;
	Future<Void> terminated;

	CrustaceanOldGeneration(CrustaceanOldServer* tLogData,
	                        TLogInterface interf,
	                        Tag remoteTag,
	                        bool isPrimary,
	                        int logRouterTags,
	                        int txsTags,
	                        UID recruitmentID,
	                        ProtocolVersion protocolVersion,
	                        TLogSpillType spillType,
	                        std::vector<Tag> tags,
	                        std::string context);

	void addref() const { crustacean_generation_retain(generation); }
	void delref() const { crustacean_generation_release(generation); }

	void countReferences();
	void count(CrustaceanMeter meter, int64_t amount) override;
	VersionMetricHandle& metric(CrustaceanMilestone milestone) override;
	void measureBlocking(Tag, double) override {}
	void adopt(Future<Void> work) override { addActor.send(work); }
	void popRouters(Version version, Version knownCommitted) override;
	bool isRemoved() const override { return removed.isReady(); }
	void end() override { endRole(Role::TRANSACTION_LOG, logId, "Error", true); }
	Reference<ILogSystem> currentLogSystem() const override { return logSystem->get(); }

	void inherit(const InitializeTLogRequest& req);
	void catchUp(Version to) { crustacean_generation_catch_up(generation, to); }
	void retire();
	Future<Void> found() const { return crustaceanRun<Void>(crustacean_generation_found, generation); }
	Future<Void> lock(ReplyPromise<TLogLockResult> reply);
	Future<Void> commit(const TLogCommitRequest& req, PromiseStream<Void> warnings);
	Future<Void> pop(const TLogPopRequest& req);
	Future<Void> openPops(const TLogEnablePopRequest& req);
	bool closePops(UID snapshot);
	Future<Void> stream(TLogPeekStreamRequest req);
	Future<Void> pull(std::vector<Tag> tags,
	                  Version begin,
	                  Optional<Version> end,
	                  bool poppedIsKnownCommitted,
	                  CrustaceanFetching fetching);

	template <class Reply>
	Future<Void> peek(Reply reply,
	                  Version begin,
	                  Tag tag,
	                  bool returnIfBlocked,
	                  bool onlySpilled,
	                  Optional<std::pair<UID, int>> sequence) {
		const auto [session, number] = sequence.orDefault(std::make_pair(UID(), -1));
		CrustaceanLogPeek peek{
			tag, begin, returnIfBlocked, onlySpilled, { session.first(), session.second() }, number
		};
		return crustaceanRun<Void>(crustacean_generation_peek,
		                           generation,
		                           peek,
		                           static_cast<CrustaceanPeekCaller*>(new CrustaceanPeekReplier<Reply>(reply)));
	}
};

#include "flow/unactorcompiler.h"
