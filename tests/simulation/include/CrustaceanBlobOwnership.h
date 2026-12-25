#pragma once
#include "CrustaceanBlobRecord.h"

struct CrustaceanBlobAssigned {
	CrustaceanBlobStamp stamp;
	uint32_t serving;
};
struct CrustaceanBlobHeir {
	CrustaceanBlobId granule;
	uint32_t stage;
};
struct CrustaceanBlobLease {
	CrustaceanBlobStamp stamp;
	CrustaceanBlobId granule;
};
struct CrustaceanBlobBid {
	CrustaceanBlobStamp stamp;
	CrustaceanBlobId unused;
	uint32_t restoring;
};
struct CrustaceanBlobLastFiles {
	Version snapshot, delta;
};
enum class CrustaceanBlobFeedPlan : uint32_t { Kept, Created };
enum class CrustaceanBlobFilesPlan : uint32_t { Unneeded, Existing, Vacant };
struct CrustaceanBlobOpening {
	CrustaceanBlobId granule;
	CrustaceanBlobFeedPlan feed;
	CrustaceanBlobFilesPlan files;
};
enum class CrustaceanBlobRequest : uint32_t { Assign, Reassign, Revoke };
enum class CrustaceanBlobOutcome : uint32_t { Applied, Outranked, Repeated };
enum class CrustaceanBlobExtent : uint32_t { Same, Different };
enum class CrustaceanBlobResumption : uint32_t { Refused, Repeated, Renewed };
enum class CrustaceanBlobClaim : uint32_t { Granted, Refused };
enum class CrustaceanBlobLock : uint32_t { Held, Lost };
enum class CrustaceanBlobStep : uint32_t { Settled, Stale, Advance, StopParent, RetireParent };

extern "C" {
CrustaceanBlobOutcome crustacean_assignment_change(CrustaceanBlobItems<CrustaceanBlobAssigned>,
                                               CrustaceanBlobRequest,
                                               CrustaceanBlobStamp,
                                               CrustaceanBlobSink<size_t> cancelled,
                                               CrustaceanBlobSink<size_t> kept);
CrustaceanBlobResumption crustacean_assignment_resume(const CrustaceanBlobAssigned*, CrustaceanBlobExtent, CrustaceanBlobStamp);
CrustaceanBlobClaim crustacean_lock_claim(CrustaceanBlobStamp proposed, CrustaceanBlobStamp previous);
int32_t crustacean_lock_check(CrustaceanBlobStamp ours, CrustaceanBlobStamp owner, CrustaceanBlobLock*);
int32_t crustacean_opening_new(const CrustaceanBlobBid*,
                               const CrustaceanBlobLease*,
                               const CrustaceanBlobId* recorded,
                               CrustaceanBlobOpening*);
int32_t crustacean_opening_durable(CrustaceanBlobFilesPlan, const CrustaceanBlobLastFiles*, Version* durable);
int32_t crustacean_inheritance_step(CrustaceanBlobItems<CrustaceanBlobHeir>,
                                    CrustaceanBlobId heir,
                                    uint32_t next,
                                    CrustaceanBlobStep*);
}

inline CrustaceanBlobAssigned toAssigned(const GranuleRangeMetadata& held) {
	return { { held.lastEpoch, held.lastSeqno }, held.activeMetadata.isValid() };
}

inline CrustaceanBlobStep inheritanceStep(const RangeResult& states,
                                      const UID& parent,
                                      const UID& heir,
                                      BlobGranuleSplitState next) {
	std::vector<CrustaceanBlobHeir> heirs;
	for (const KeyValueRef& state : states) {
		std::pair<UID, UID> granules = decodeBlobGranuleSplitKey(state.key);
		BlobGranuleSplitState stage = decodeBlobGranuleSplitValue(state.value).first;
		ASSERT(granules.first == parent);
		heirs.push_back({ toCrustacean(granules.second), stage });
	}
	CrustaceanBlobStep step;
	crustaceanThrow(crustacean_inheritance_step(toItems(heirs), toCrustacean(heir), next, &step));
	return step;
}

inline CrustaceanBlobOpening openingOf(const AssignBlobRangeRequest& req,
                                   const UID& unusedID,
                                   bool restoring,
                                   const Optional<Value>& lock,
                                   const Optional<GranuleHistory>& history) {
	CrustaceanBlobBid bid{ { req.managerEpoch, req.managerSeqno }, toCrustacean(unusedID), restoring };
	Optional<CrustaceanBlobLease> lease;
	if (lock.present()) {
		std::tuple<int64_t, int64_t, UID> owner = decodeBlobGranuleLockValue(lock.get());
		lease = CrustaceanBlobLease{ { std::get<0>(owner), std::get<1>(owner) }, toCrustacean(std::get<2>(owner)) };
	}
	Optional<CrustaceanBlobId> recorded;
	if (history.present()) {
		recorded = toCrustacean(history.get().value.granuleID);
	}
	CrustaceanBlobOpening opening;
	int32_t code = crustacean_opening_new(&bid,
	                                      lease.present() ? &lease.get() : nullptr,
	                                      recorded.present() ? &recorded.get() : nullptr,
	                                      &opening);
	crustaceanThrow(code);
	return opening;
}

inline Version lastVersion(const std::vector<BlobFileIndex>& files) {
	return files.empty() ? invalidVersion : files.back().version;
}

inline Version durableVersion(CrustaceanBlobFilesPlan plan, const GranuleFiles& files) {
	CrustaceanBlobLastFiles last{ lastVersion(files.snapshotFiles), lastVersion(files.deltaFiles) };
	Version durable;
	crustaceanThrow(crustacean_opening_durable(plan, &last, &durable));
	return durable;
}
