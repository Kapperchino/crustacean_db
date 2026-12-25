#pragma once
#include "CrustaceanRestore.h"

struct CrustaceanDelivered {
	CrustaceanDated dated;
	int64_t bytes;
};

struct CrustaceanShipment {
	CrustaceanRestoreAsset asset;
	int64_t index;
	const CrustaceanDelivered* changes;
	size_t count;
	int32_t batch, isRangeFile;
};

struct CrustaceanApplierKnobs {
	CrustaceanRoleKnobs role;
	double transactionBytes = SERVER_KNOBS->FASTRESTORE_TXN_BATCH_MAX_BYTES;
	double transactionClears = SERVER_KNOBS->FASTRESTORE_TXN_CLEAR_MAX;
	int64_t transactionRetries = SERVER_KNOBS->FASTRESTORE_TXN_RETRY_MAX;
	double transactionDelaySeconds = SERVER_KNOBS->FASTRESTORE_TXN_EXTRA_DELAY;
	int64_t fetchedKeys = SERVER_KNOBS->FASTRESTORE_APPLIER_FETCH_KEYS_SIZE;
	double initialWriteMegabytes = SERVER_KNOBS->FASTRESTORE_WRITE_BW_MB / SERVER_KNOBS->FASTRESTORE_NUM_APPLIERS;
	int64_t atomicWeight = CLIENT_KNOBS->FASTRESTORE_ATOMICOP_WEIGHT;
	int64_t tracedRequests = SERVER_KNOBS->FASTRESTORE_NUM_TRACE_EVENTS;
	int64_t longestValue = CLIENT_KNOBS->VALUE_SIZE_LIMIT;
	int32_t skipsDatabase = SERVER_KNOBS->FASTRESTORE_NOT_WRITE_DB;
};

struct CrustaceanRawApplier;

extern "C" {
CrustaceanRawApplier* crustacean_applier_new(CrustaceanBackupUid, DatabaseContext*, CrustaceanApplierKnobs);
void crustacean_applier_drop(CrustaceanRawApplier*);
uint64_t crustacean_applier_perform(CrustaceanRawApplier*, CrustaceanChore, CrustaceanCompletion);
uint64_t crustacean_applier_heartbeat(CrustaceanRawApplier*, CrustaceanReply, CrustaceanCompletion);
uint64_t crustacean_applier_initialize(CrustaceanRawApplier*, int32_t batch, CrustaceanReply, CrustaceanCompletion);
uint64_t crustacean_applier_receive(CrustaceanRawApplier*, CrustaceanShipment, CrustaceanReply, CrustaceanCompletion);
uint64_t crustacean_applier_write(CrustaceanRawApplier*, int32_t batch, CrustaceanReply, CrustaceanCompletion);
CrustaceanOutcome crustacean_applier_adjust_rate(CrustaceanRawApplier*,
                                                 int32_t batch,
                                                 double megabytes,
                                                 CrustaceanReply);
void crustacean_applier_finish(CrustaceanRawApplier*, int32_t terminates, CrustaceanReply);
}

class CrustaceanApplier : public ReferenceCounted<CrustaceanApplier>, NonCopyable {
public:
	CrustaceanApplier(UID id, const Database& database)
	  : identity(id), applier(crustacean_applier_new(toCrustacean(id), toCrustacean(database), {})) {}
	~CrustaceanApplier() { crustacean_applier_drop(applier); }

	UID id() const { return identity; }

	Future<Void> perform(CrustaceanChore chore) {
		return run([=](auto completion) { return crustacean_applier_perform(applier, chore, completion); });
	}
	Future<Void> answerHeartbeat(const RestoreSimpleRequest& req) {
		return run([&](auto completion) {
			return crustacean_applier_heartbeat(applier, toCommonReply(req.reply, identity), completion);
		});
	}
	Future<Void> initialize(const RestoreVersionBatchRequest& req) {
		return run([&](auto completion) {
			return crustacean_applier_initialize(
			    applier, req.batchIndex, toCommonReply(req.reply, identity), completion);
		});
	}
	Future<Void> write(const RestoreVersionBatchRequest& req) {
		return run([&](auto completion) {
			return crustacean_applier_write(applier, req.batchIndex, toCommonReply(req.reply, identity), completion);
		});
	}
	Future<Void> receive(const RestoreSendVersionedMutationsRequest& req) {
		std::vector<CrustaceanDelivered> changes;
		changes.reserve(req.versionedMutations.size());
		for (const VersionedMutation& versioned : req.versionedMutations) {
			changes.push_back({ { versioned.version.version,
			                      versioned.version.sub,
			                      versioned.mutation.type,
			                      toCrustacean(versioned.mutation.param1),
			                      toCrustacean(versioned.mutation.param2) },
			                    versioned.mutation.totalSize() });
		}
		CrustaceanShipment shipment{
			toCrustacean(req.asset), req.msgIndex, changes.data(), changes.size(), req.batchIndex, req.isRangeFile
		};
		return run([&](auto completion) {
			return crustacean_applier_receive(applier, shipment, toCommonReply(req.reply, identity), completion);
		});
	}
	void adjustRate(const RestoreUpdateRateRequest& req) {
		auto convert = [id = identity](double remaining) { return RestoreUpdateRateReply(id, remaining); };
		demand(crustacean_applier_adjust_rate(applier, req.batchIndex, req.writeMB, toReply(req.reply, convert)));
	}
	void finish(const RestoreFinishRequest& req) {
		crustacean_applier_finish(applier, req.terminate, toCommonReply(req.reply, identity));
	}

private:
	template <class Start>
	static Future<Void> run(Start start) {
		return CrustaceanActor<Void>::run(start);
	}

	const UID identity;
	CrustaceanRawApplier* const applier;
};
