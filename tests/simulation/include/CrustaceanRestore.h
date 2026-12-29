#pragma once
#include "CrustaceanBackup.h"
#include "CrustaceanDatabase.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/RestoreUtil.h"
#include "fdbserver/RestoreWorkerInterface.actor.h"
#include <bit>

using CrustaceanRoster = std::map<UID, RestoreWorkerInterface>;

struct CrustaceanReply {
	void* context;
	void (*answer)(void*, double);
	void (*abandon)(void*);
};

template <class Answer, class Convert>
CrustaceanReply toReply(const ReplyPromise<Answer>& reply, Convert convert) {
	struct Pending {
		ReplyPromise<Answer> reply;
		Convert convert;
	};
	return { new Pending{ reply, convert },
		     [](void* context, double value) {
		         std::unique_ptr<Pending> pending(static_cast<Pending*>(context));
		         pending->reply.send(pending->convert(value));
		     },
		     [](void* context) { delete static_cast<Pending*>(context); } };
}

inline CrustaceanReply toCommonReply(const ReplyPromise<RestoreCommonReply>& reply, UID id) {
	return toReply(reply, [id](double repeated) { return RestoreCommonReply(id, repeated != 0); });
}

struct CrustaceanRestoreAsset {
	CrustaceanBackupUid id;
	int64_t begin, end;
	CrustaceanSpan range;
	CrustaceanKey name, added, removed;
	int64_t offset, length;
	int32_t file, partition, batch;
};

inline CrustaceanRestoreAsset toCrustacean(const RestoreAsset& asset) {
	return { toCrustacean(asset.uid),
		     asset.beginVersion,
		     asset.endVersion,
		     { toCrustacean(asset.range.begin), toCrustacean(asset.range.end) },
		     toCrustacean(StringRef(asset.filename)),
		     toCrustacean(asset.addPrefix),
		     toCrustacean(asset.removePrefix),
		     asset.offset,
		     asset.len,
		     asset.fileIndex,
		     asset.partitionId,
		     asset.batchIndex };
}

struct CrustaceanDated {
	int64_t version;
	uint32_t sub;
	int32_t kind;
	CrustaceanKey first, second;
};

struct CrustaceanSample {
	CrustaceanKey key;
	int64_t bytes;
};

struct CrustaceanRoute {
	CrustaceanKey begin;
	CrustaceanBackupUid applier;
};

struct CrustaceanRangeVersion {
	CrustaceanSpan range;
	int64_t version;
};

inline UID toUid(CrustaceanBackupUid id) {
	return UID(id.part[0], id.part[1]);
}

struct CrustaceanRoleKnobs {
	double softMemoryMegabytes = SERVER_KNOBS->FASTRESTORE_MEMORY_THRESHOLD_MB_SOFT;
	double memoryWaitSeconds = SERVER_KNOBS->FASTRESTORE_WAIT_FOR_MEMORY_LATENCY;
	double usageSeconds = SERVER_KNOBS->FASTRESTORE_UPDATE_PROCESS_STATS_INTERVAL;
	double loggingSeconds = SERVER_KNOBS->FASTRESTORE_ROLE_LOGGING_DELAY;
	double targetCpuPercent = SERVER_KNOBS->FASTRESTORE_SCHED_TARGET_CPU_PERCENT;
	double maximumCpuPercent = SERVER_KNOBS->FASTRESTORE_SCHED_MAX_CPU_PERCENT;
	int64_t parallelBatches = SERVER_KNOBS->FASTRESTORE_VB_PARALLELISM;
};

struct CrustaceanRequestKnobs {
	int64_t parallelReplies = SERVER_KNOBS->FASTRESTORE_REQBATCH_PARALLEL;
	int64_t stragglerSeconds = SERVER_KNOBS->FASTRESTORE_STRAGGLER_THRESHOLD_SECONDS;
	int32_t logs = SERVER_KNOBS->FASTRESTORE_REQBATCH_LOG;
	int32_t profiles = SERVER_KNOBS->FASTRESTORE_TRACK_REQUEST_LATENCY;
};

struct CrustaceanErrands {
	virtual ~CrustaceanErrands() {}
	virtual size_t count() const = 0;
	virtual UID recipient(size_t index) const = 0;
	virtual std::string describe(size_t index) const = 0;
	virtual CrustaceanOperation* send(size_t index) = 0;
	virtual void renew() = 0;
};

inline uint64_t encode(const RestoreCommonReply& reply) {
	return reply.isDuplicated;
}
inline uint64_t encode(const RestoreLoadFileReply& reply) {
	return reply.isDuplicated;
}
inline uint64_t encode(const RestoreUpdateRateReply& reply) {
	return std::bit_cast<uint64_t>(reply.remainMB);
}
inline uint64_t encode(const RestoreRecruitRoleReply& reply) {
	return reinterpret_cast<uint64_t>(new RestoreRecruitRoleReply(reply));
}

template <class Interface, class Request>
class CrustaceanErrandsFor final : public CrustaceanErrands {
public:
	CrustaceanErrandsFor(RequestStream<Request> Interface::*channel,
	                  const std::map<UID, Interface>& roles,
	                  std::vector<std::pair<UID, Request>> requests,
	                  TaskPriority priority)
	  : channel(channel), roles(roles), requests(std::move(requests)), priority(priority) {}

	size_t count() const override { return requests.size(); }
	UID recipient(size_t index) const override { return requests[index].first; }
	std::string describe(size_t index) const override { return requests[index].second.toString(); }
	CrustaceanOperation* send(size_t index) override {
		const auto& [id, request] = requests[index];
		return toOperation((roles.at(id).*channel).getReply(request, priority));
	}
	void renew() override {
		for (auto& [id, request] : requests) {
			resetReply(request);
		}
	}

private:
	RequestStream<Request> Interface::*const channel;
	const std::map<UID, Interface> roles;
	std::vector<std::pair<UID, Request>> requests;
	const TaskPriority priority;
};

template <class Interface, class Request>
CrustaceanErrands* toErrands(RequestStream<Request> Interface::*channel,
                         const std::map<UID, Interface>& roles,
                         std::vector<std::pair<UID, Request>> requests,
                         TaskPriority priority = TaskPriority::Low) {
	return new CrustaceanErrandsFor<Interface, Request>(channel, roles, std::move(requests), priority);
}

template <class Request, class Interface, class Make>
std::vector<std::pair<UID, Request>> requestsTo(const std::map<UID, Interface>& roles, Make make) {
	std::vector<std::pair<UID, Request>> requests;
	requests.reserve(roles.size());
	for (const auto& [id, role] : roles) {
		requests.emplace_back(id, make());
	}
	return requests;
}

template <class... Visitors>
struct CrustaceanOverloads : Visitors... {
	using Visitors::operator()...;
};
