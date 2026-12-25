#pragma once
#include "CrustaceanBlobRecord.h"

struct CrustaceanBlobListing {
	CrustaceanKey begin;
	int32_t blobbed;
};
struct CrustaceanBlobHolding {
	CrustaceanSpan range;
	CrustaceanBlobId worker;
};
struct CrustaceanBlobSettlement {
	CrustaceanSpan range;
	CrustaceanBlobId worker, affinity;
	CrustaceanBlobStamp stamp;
};
struct CrustaceanBlobCandidate {
	CrustaceanSpan range;
	CrustaceanBlobId granule;
	int64_t since;
};
struct CrustaceanBlobReport {
	CrustaceanSpan range;
	CrustaceanBlobId granule;
	int64_t since;
	CrustaceanBlobStamp current, assigned;
	int64_t blocked;
	int32_t split;
};
struct CrustaceanBlobFailure {
	CrustaceanBlobId worker;
	uint32_t failed;
};
struct CrustaceanBlobLimits {
	size_t granules, keyBytes;
	int64_t granuleBytes, writtenPerKSec;
};
struct CrustaceanBlobWeight {
	int64_t bytes, writtenPerKSec;
};
struct CrustaceanBlobPurge {
	int64_t until;
	uint32_t everything;
};
struct CrustaceanBlobIntent {
	CrustaceanSpan range;
	CrustaceanBlobPurge purge;
};
struct CrustaceanBlobRemoval {
	CrustaceanBlobId granule;
	CrustaceanBlobAncestor place;
	const CrustaceanBlobId* mergedInto;
	CrustaceanBlobItems<size_t> after;
};
struct CrustaceanBlobTrim {
	CrustaceanBlobId granule;
	CrustaceanSpan range;
};
struct CrustaceanBlobExpired {
	size_t snapshots, deltas;
};
enum class CrustaceanBlobDispatch : uint32_t { Outdated, Withheld, Replacing, Alongside };
struct CrustaceanBlobOrder {
	int64_t seqno;
	CrustaceanBlobDispatch dispatch;
};
enum class CrustaceanBlobVerdict : uint32_t { Ignore, Recall, KeepFlushing, Evaluate, Nominate };
struct CrustaceanBlobRawManager;
struct CrustaceanBlobRawWindow;
struct CrustaceanBlobRawReconciliation;
struct CrustaceanBlobRawExcavation;

extern "C" {
CrustaceanBlobRawManager* crustacean_manager_new();
void crustacean_manager_drop(CrustaceanBlobRawManager*);
void crustacean_manager_list(CrustaceanBlobRawManager*,
                             CrustaceanBlobItems<CrustaceanBlobListing>,
                             CrustaceanBlobSink<CrustaceanSpan> added,
                             CrustaceanBlobSink<CrustaceanSpan> removed);
void crustacean_manager_relist(CrustaceanBlobRawManager*,
                               CrustaceanSpan range,
                               int32_t blobbed,
                               CrustaceanBlobSink<CrustaceanSpan> added,
                               CrustaceanBlobSink<CrustaceanSpan> removed);
void crustacean_manager_note(CrustaceanBlobRawManager*, CrustaceanSpan range, int32_t blobbed);
void crustacean_manager_listings(const CrustaceanBlobRawManager*, CrustaceanBlobSink<CrustaceanBlobListing>);
void crustacean_manager_blobbed(const CrustaceanBlobRawManager*, CrustaceanSpan range, CrustaceanBlobSink<CrustaceanSpan>);
int32_t crustacean_manager_found(CrustaceanBlobRawManager*, CrustaceanSpan range);
void crustacean_manager_owned(const CrustaceanBlobRawManager*, CrustaceanSpan range, CrustaceanBlobSink<CrustaceanBlobHolding>);
void crustacean_manager_owned_by(const CrustaceanBlobRawManager*,
                                 const CrustaceanBlobId* worker,
                                 CrustaceanBlobSink<CrustaceanSpan>);
size_t crustacean_manager_granules(const CrustaceanBlobRawManager*);
void crustacean_manager_granule(const CrustaceanBlobRawManager*, size_t index, CrustaceanBlobSink<CrustaceanBlobHolding>);
int64_t crustacean_manager_next_seqno(const CrustaceanBlobRawManager*);
int64_t crustacean_manager_take_seqno(CrustaceanBlobRawManager*);
int32_t crustacean_manager_assign(CrustaceanBlobRawManager*,
                                  CrustaceanSpan range,
                                  const CrustaceanBlobId* worker,
                                  uint32_t continues,
                                  CrustaceanBlobOrder*);
void crustacean_manager_appoint(CrustaceanBlobRawManager*, CrustaceanSpan range, const CrustaceanBlobId* worker);
int32_t crustacean_manager_recall(CrustaceanBlobRawManager*,
                                  CrustaceanSpan range,
                                  const CrustaceanBlobId* worker,
                                  int64_t* seqno,
                                  CrustaceanBlobSink<CrustaceanBlobId> owners);
void crustacean_manager_adopt(CrustaceanBlobRawManager*, CrustaceanSpan range, const CrustaceanBlobId* worker);
void crustacean_manager_guard_recovered(CrustaceanBlobRawManager*, CrustaceanSpan range, int64_t epoch);
void crustacean_manager_hire(CrustaceanBlobRawManager*, const CrustaceanBlobId* worker);
void crustacean_manager_dismiss(CrustaceanBlobRawManager*, const CrustaceanBlobId* worker);
void crustacean_manager_weigh(CrustaceanBlobRawManager*, const CrustaceanBlobId* worker, int64_t granules);
int32_t crustacean_manager_may_avoid(const CrustaceanBlobRawManager*, const CrustaceanBlobFailure*);
void crustacean_manager_candidates(const CrustaceanBlobRawManager*,
                                   CrustaceanBlobItems<CrustaceanBlobId> order,
                                   const CrustaceanBlobFailure*,
                                   uint32_t tails,
                                   CrustaceanBlobSink<CrustaceanBlobId>);
void crustacean_manager_purge(CrustaceanBlobRawManager*, CrustaceanSpan range);
int32_t crustacean_manager_is_purging(const CrustaceanBlobRawManager*, CrustaceanSpan range);
int32_t crustacean_manager_judge(CrustaceanBlobRawManager*,
                                 const CrustaceanBlobReport*,
                                 CrustaceanBlobItems<uint32_t> activities,
                                 CrustaceanBlobVerdict*);
void crustacean_manager_evaluated(CrustaceanBlobRawManager*,
                                  CrustaceanSpan range,
                                  const CrustaceanBlobStamp* current,
                                  const CrustaceanBlobStamp* assigned);
void crustacean_manager_boundaries(const CrustaceanBlobRawManager*, size_t* hard, size_t* soft);
int32_t crustacean_manager_is_hard(const CrustaceanBlobRawManager*, CrustaceanKey);
void crustacean_manager_soften(CrustaceanBlobRawManager*, CrustaceanKey);
void crustacean_manager_dissolve(CrustaceanBlobRawManager*, CrustaceanKey);
void crustacean_manager_survey(CrustaceanBlobRawManager*,
                               size_t most,
                               CrustaceanBlobSink<CrustaceanBlobItems<CrustaceanBlobCandidate>>);
int32_t crustacean_manager_is_merging(const CrustaceanBlobRawManager*, CrustaceanSpan range);
int32_t crustacean_manager_start_merge(CrustaceanBlobRawManager*,
                                       CrustaceanBlobItems<CrustaceanBlobCandidate>,
                                       CrustaceanBlobSink<CrustaceanSpan>);
void crustacean_manager_merge_until(CrustaceanBlobRawManager*, CrustaceanSpan range, int64_t until);
void crustacean_manager_forget_merge(CrustaceanBlobRawManager*, CrustaceanSpan range);
void crustacean_manager_finish_merge(CrustaceanBlobRawManager*, CrustaceanSpan range, const CrustaceanBlobStamp*);
int32_t crustacean_manager_resume_merge(CrustaceanBlobRawManager*, CrustaceanSpan range, int64_t until);
CrustaceanBlobRawWindow* crustacean_window_new(const CrustaceanBlobLimits*);
void crustacean_window_drop(CrustaceanBlobRawWindow*);
void crustacean_window_offer(CrustaceanBlobRawWindow*,
                             const CrustaceanBlobCandidate*,
                             const CrustaceanBlobWeight*,
                             CrustaceanBlobSink<CrustaceanBlobCandidate> ready);
CrustaceanBlobRawReconciliation* crustacean_reconciliation_new();
void crustacean_reconciliation_drop(CrustaceanBlobRawReconciliation*);
int32_t crustacean_reconciliation_report(CrustaceanBlobRawReconciliation*,
                                         CrustaceanSpan range,
                                         const CrustaceanBlobId* worker,
                                         const CrustaceanBlobStamp*);
void crustacean_reconciliation_settle(const CrustaceanBlobRawReconciliation*,
                                      CrustaceanBlobSink<CrustaceanBlobHolding> outdated,
                                      CrustaceanBlobSink<CrustaceanBlobSettlement>);
size_t crustacean_purges_gather(CrustaceanBlobItems<CrustaceanBlobIntent>, CrustaceanBlobSink<CrustaceanBlobIntent>);
CrustaceanBlobRawExcavation* crustacean_excavation_new(const CrustaceanBlobPurge*);
void crustacean_excavation_drop(CrustaceanBlobRawExcavation*);
void crustacean_excavation_begin_at(CrustaceanBlobRawExcavation*, const CrustaceanBlobAncestor*);
int32_t crustacean_excavation_wanted(const CrustaceanBlobRawExcavation*, CrustaceanBlobAncestor*);
int32_t crustacean_excavation_supply(CrustaceanBlobRawExcavation*, const CrustaceanBlobRecord*);
int32_t crustacean_excavation_plan(const CrustaceanBlobRawExcavation*,
                                   size_t* visited,
                                   CrustaceanBlobSink<CrustaceanBlobRemoval>,
                                   CrustaceanBlobSink<CrustaceanBlobTrim>);
int32_t crustacean_expired_files(CrustaceanBlobItems<Version> snapshots,
                                 CrustaceanBlobItems<Version> deltas,
                                 int64_t until,
                                 CrustaceanBlobExpired*);
int64_t crustacean_split_threshold(int64_t target, uint32_t writeHot, uint32_t growth);
int32_t crustacean_split_thin_out(size_t points, size_t kept, CrustaceanBlobSink<size_t>);
}


class GranuleHolding {
public:
	GranuleHolding(const CrustaceanBlobHolding& holding) : held(toRef(holding.range)), worker(toUID(holding.worker)) {}

	const KeyRange& range() const { return held; }
	KeyRef begin() const { return held.begin; }
	KeyRef end() const { return held.end; }
	const UID& value() const { return worker; }
	const UID& cvalue() const { return worker; }

private:
	KeyRange held;
	UID worker;
};
struct GranuleSettlement {
	KeyRange range;
	UID worker, affinity;
	int64_t epoch;
};
struct GranulePurge {
	KeyRange range;
	Version version;
	bool force;
};
struct GranuleDeletion {
	UID granuleID;
	KeyRange range;
	Version startVersion;
	Optional<UID> mergeChildID;
	std::vector<size_t> after;
};
struct GranuleTrim {
	UID granuleID;
	KeyRange range;
};
typedef std::tuple<UID, KeyRange, Version> MergeableGranule;
typedef std::vector<MergeableGranule> MergeableGranules;

static inline CrustaceanBlobCandidate toCrustacean(const MergeableGranule& granule) {
	return { toCrustacean(std::get<1>(granule)), toCrustacean(std::get<0>(granule)), std::get<2>(granule) };
}
inline MergeableGranules toGranules(CrustaceanBlobItems<CrustaceanBlobCandidate> candidates) {
	MergeableGranules granules;
	for (const CrustaceanBlobCandidate& candidate : candidates) {
		granules.emplace_back(toUID(candidate.granule), toRef(candidate.range), candidate.since);
	}
	return granules;
}

inline auto appendTo(Arena& arena, VectorRef<KeyRangeRef>* ranges) {
	return [&arena, ranges](CrustaceanBlobItems<CrustaceanSpan> spans) {
		for (const CrustaceanSpan& span : spans) {
			ranges->push_back_deep(arena, toRef(span));
		}
	};
}
inline auto appendTo(std::vector<KeyRange>& ranges) {
	return [&ranges](CrustaceanBlobItems<CrustaceanSpan> spans) {
		for (const CrustaceanSpan& span : spans) {
			ranges.push_back(toRef(span));
		}
	};
}
inline auto appendTo(std::vector<UID>& ids) {
	return [&ids](CrustaceanBlobItems<CrustaceanBlobId> given) {
		for (const CrustaceanBlobId& id : given) {
			ids.push_back(toUID(id));
		}
	};
}
inline auto appendTo(std::vector<GranuleHolding>& granules) {
	return [&granules](CrustaceanBlobItems<CrustaceanBlobHolding> holdings) {
		for (const CrustaceanBlobHolding& holding : holdings) {
			granules.emplace_back(holding);
		}
	};
}
class CrustaceanBlobManager : NonCopyable {
public:
	CrustaceanBlobManager() : raw(crustacean_manager_new()) {}
	~CrustaceanBlobManager() { crustacean_manager_drop(raw); }

	void list(const RangeResult& rows,
	          Arena& arena,
	          VectorRef<KeyRangeRef>* rangesToAdd,
	          VectorRef<KeyRangeRef>* rangesToRemove) {
		std::vector<CrustaceanBlobListing> listings;
		for (const KeyValueRef& row : rows) {
			listings.push_back({ toCrustacean(row.key), isBlobRangeActive(row.value) });
		}
		auto add = appendTo(arena, rangesToAdd);
		auto remove = appendTo(arena, rangesToRemove);
		crustacean_manager_list(
		    raw, toItems(listings), toSink<CrustaceanSpan>(add), toSink<CrustaceanSpan>(remove));
		if (EXPENSIVE_VALIDATION) {
			validateCoalesced();
		}
	}
	void relist(const KeyRangeRef& range,
	            bool active,
	            Arena& arena,
	            VectorRef<KeyRangeRef>* rangesToAdd,
	            VectorRef<KeyRangeRef>* rangesToRemove) {
		auto add = appendTo(arena, rangesToAdd);
		auto remove = appendTo(arena, rangesToRemove);
		crustacean_manager_relist(
		    raw, toCrustacean(range), active, toSink<CrustaceanSpan>(add), toSink<CrustaceanSpan>(remove));
	}
	void noteBlobRange(const KeyRangeRef& range, bool active) {
		crustacean_manager_note(raw, toCrustacean(range), active);
	}
	std::vector<KeyRange> blobRanges(const KeyRangeRef& range) const {
		std::vector<KeyRange> ranges;
		auto collect = appendTo(ranges);
		crustacean_manager_blobbed(raw, toCrustacean(range), toSink<CrustaceanSpan>(collect));
		return ranges;
	}
	void eachBlobRange(std::vector<std::pair<KeyRangeRef, bool>>& ranges) const {
		auto collect = [&ranges](CrustaceanBlobItems<CrustaceanBlobListing> listings) {
			for (size_t index = 0; index < listings.count; index++) {
				KeyRef end = index + 1 < listings.count ? toRef(listings.first[index + 1].begin) : normalKeys.end;
				KeyRangeRef range(toRef(listings.first[index].begin), end);
				ranges.emplace_back(range, listings.first[index].blobbed);
			}
		};
		crustacean_manager_listings(raw, toSink<CrustaceanBlobListing>(collect));
	}
	void validateCoalesced() const {
		std::vector<std::pair<KeyRangeRef, bool>> ranges;
		eachBlobRange(ranges);
		for (size_t index = 1; index < ranges.size(); index++) {
			ASSERT(ranges[index - 1].second != ranges[index].second);
		}
	}

	void addUnsplitRange(const KeyRangeRef& range) {
		crustaceanThrow(crustacean_manager_found(raw, toCrustacean(range)));
	}
	std::vector<GranuleHolding> granules(const KeyRangeRef& range) const {
		std::vector<GranuleHolding> granules;
		auto collect = appendTo(granules);
		crustacean_manager_owned(raw, toCrustacean(range), toSink<CrustaceanBlobHolding>(collect));
		return granules;
	}
	std::vector<KeyRange> granulesOf(const UID& worker) const {
		std::vector<KeyRange> ranges;
		auto collect = appendTo(ranges);
		CrustaceanBlobId id = toCrustacean(worker);
		crustacean_manager_owned_by(raw, &id, toSink<CrustaceanSpan>(collect));
		return ranges;
	}
	GranuleHolding randomGranule() const {
		std::vector<GranuleHolding> granules;
		auto collect = appendTo(granules);
		int count = crustacean_manager_granules(raw);
		crustacean_manager_granule(
		    raw, deterministicRandom()->randomInt(0, count), toSink<CrustaceanBlobHolding>(collect));
		return granules.front();
	}

	int64_t nextSeqno() const { return crustacean_manager_next_seqno(raw); }
	int64_t takeSeqno() { return crustacean_manager_take_seqno(raw); }
	CrustaceanBlobOrder assign(const KeyRangeRef& range, const UID& worker, bool continues) {
		CrustaceanBlobOrder order;
		CrustaceanBlobId id = toCrustacean(worker);
		crustaceanThrow(crustacean_manager_assign(raw, toCrustacean(range), &id, continues, &order));
		return order;
	}
	void appoint(const KeyRangeRef& range, const UID& worker) {
		CrustaceanBlobId id = toCrustacean(worker);
		crustacean_manager_appoint(raw, toCrustacean(range), &id);
	}
	std::vector<UID> recall(const KeyRangeRef& range, const Optional<UID>& worker, int64_t* seqno) {
		std::vector<UID> owners;
		auto collect = appendTo(owners);
		CrustaceanBlobId id = toCrustacean(worker.orDefault(UID()));
		int32_t code = crustacean_manager_recall(
		    raw, toCrustacean(range), worker.present() ? &id : nullptr, seqno, toSink<CrustaceanBlobId>(collect));
		crustaceanThrow(code);
		return owners;
	}
	void adopt(const KeyRangeRef& range, const UID& worker) {
		CrustaceanBlobId id = toCrustacean(worker);
		crustacean_manager_adopt(raw, toCrustacean(range), &id);
	}
	void guardRecovered(const KeyRangeRef& range, int64_t epoch) {
		crustacean_manager_guard_recovered(raw, toCrustacean(range), epoch);
	}

	void hire(const UID& worker) {
		CrustaceanBlobId id = toCrustacean(worker);
		crustacean_manager_hire(raw, &id);
	}
	void dismiss(const UID& worker) {
		CrustaceanBlobId id = toCrustacean(worker);
		crustacean_manager_dismiss(raw, &id);
	}
	void setGranuleCount(const UID& worker, int64_t granules) {
		CrustaceanBlobId id = toCrustacean(worker);
		crustacean_manager_weigh(raw, &id, granules);
	}
	UID pickWorker(const std::vector<UID>& workers, const Optional<std::pair<UID, Error>>& previousFailure) const {
		std::vector<CrustaceanBlobId> order;
		for (const UID& worker : workers) {
			order.push_back(toCrustacean(worker));
		}
		CrustaceanBlobFailure failure;
		if (previousFailure.present()) {
			failure = { toCrustacean(previousFailure.get().first),
				        previousFailure.get().second.code() != error_code_blob_worker_full };
		}
		const CrustaceanBlobFailure* failed = previousFailure.present() ? &failure : nullptr;
		bool heads = crustacean_manager_may_avoid(raw, failed) && deterministicRandom()->coinflip();
		std::vector<UID> candidates;
		auto collect = appendTo(candidates);
		crustacean_manager_candidates(raw, toItems(order), failed, !heads, toSink<CrustaceanBlobId>(collect));
		return candidates[deterministicRandom()->randomInt(0, candidates.size())];
	}

	void forcePurge(const KeyRangeRef& range) { crustacean_manager_purge(raw, toCrustacean(range)); }
	bool isForcePurging(const KeyRangeRef& range) const {
		return crustacean_manager_is_purging(raw, toCrustacean(range));
	}

	CrustaceanBlobVerdict judge(const GranuleStatusReply& status, const std::vector<uint32_t>& activities) {
		CrustaceanBlobReport report{ toCrustacean(status.granuleRange),
			                     toCrustacean(status.granuleID),
			                     status.startVersion,
			                     { status.continueEpoch, status.continueSeqno },
			                     { status.originalEpoch, status.originalSeqno },
			                     status.blockedVersion,
			                     status.doSplit };
		CrustaceanBlobVerdict verdict;
		crustaceanThrow(crustacean_manager_judge(raw, &report, toItems(activities), &verdict));
		return verdict;
	}
	void finishSplit(const KeyRangeRef& range, CrustaceanBlobStamp current, CrustaceanBlobStamp assigned) {
		crustacean_manager_evaluated(raw, toCrustacean(range), &current, &assigned);
	}

	size_t hardBoundaries() const { return boundaries().first; }
	size_t softBoundaries() const { return boundaries().second; }
	bool isHardBoundary(const KeyRef& key) const { return crustacean_manager_is_hard(raw, toCrustacean(key)); }
	void addSoftBoundary(const KeyRef& key) { crustacean_manager_soften(raw, toCrustacean(key)); }
	void removeSoftBoundary(const KeyRef& key) { crustacean_manager_dissolve(raw, toCrustacean(key)); }

	std::vector<MergeableGranules> surveyMerges(size_t most) {
		std::vector<MergeableGranules> groups;
		auto collect = [&groups](CrustaceanBlobItems<CrustaceanBlobItems<CrustaceanBlobCandidate>> runs) {
			for (const CrustaceanBlobItems<CrustaceanBlobCandidate>& run : runs) {
				groups.push_back(toGranules(run));
			}
		};
		crustacean_manager_survey(raw, most, toSink<CrustaceanBlobItems<CrustaceanBlobCandidate>>(collect));
		return groups;
	}
	bool isMergeActive(const KeyRangeRef& range) const {
		return crustacean_manager_is_merging(raw, toCrustacean(range));
	}
	Optional<KeyRange> startMerge(const MergeableGranules& granules) {
		std::vector<CrustaceanBlobCandidate> run;
		for (const MergeableGranule& granule : granules) {
			run.push_back(toCrustacean(granule));
		}
		std::vector<KeyRange> merged;
		auto collect = appendTo(merged);
		crustaceanThrow(crustacean_manager_start_merge(raw, toItems(run), toSink<CrustaceanSpan>(collect)));
		return merged.empty() ? Optional<KeyRange>() : merged.front();
	}
	void setMergeVersion(const KeyRangeRef& range, Version version) {
		crustacean_manager_merge_until(raw, toCrustacean(range), version);
	}
	void forgetMerge(const KeyRangeRef& range) { crustacean_manager_forget_merge(raw, toCrustacean(range)); }
	void finishMerge(const KeyRangeRef& range, CrustaceanBlobStamp stamp) {
		crustacean_manager_finish_merge(raw, toCrustacean(range), &stamp);
	}
	void resumeMerge(const KeyRangeRef& range, Version version) {
		crustaceanThrow(crustacean_manager_resume_merge(raw, toCrustacean(range), version));
	}

private:
	std::pair<size_t, size_t> boundaries() const {
		size_t hard, soft;
		crustacean_manager_boundaries(raw, &hard, &soft);
		return { hard, soft };
	}


	CrustaceanBlobRawManager* raw;
};

class CrustaceanBlobWindow {
public:
	CrustaceanBlobWindow() {
		CrustaceanBlobLimits limits{ size_t(SERVER_KNOBS->BG_MAX_MERGE_FANIN),
			                     size_t(CLIENT_KNOBS->VALUE_SIZE_LIMIT / 2),
			                     SERVER_KNOBS->BG_SNAPSHOT_FILE_TARGET_BYTES,
			                     SERVER_KNOBS->SHARD_MIN_BYTES_PER_KSEC };
		raw.reset(crustacean_window_new(&limits));
	}
	MergeableGranules offer(const MergeableGranule& granule, const StorageMetrics& metrics) {
		CrustaceanBlobCandidate candidate = toCrustacean(granule);
		return take(&candidate, { metrics.bytes, metrics.bytesWrittenPerKSecond });
	}
	MergeableGranules finish() { return take(nullptr, { 0, 0 }); }

private:
	MergeableGranules take(const CrustaceanBlobCandidate* candidate, CrustaceanBlobWeight weight) {
		MergeableGranules ready;
		auto collect = [&ready](CrustaceanBlobItems<CrustaceanBlobCandidate> run) { ready = toGranules(run); };
		crustacean_window_offer(raw.get(), candidate, &weight, toSink<CrustaceanBlobCandidate>(collect));
		return ready;
	}

	struct Drop {
		void operator()(CrustaceanBlobRawWindow* window) const { crustacean_window_drop(window); }
	};
	std::unique_ptr<CrustaceanBlobRawWindow, Drop> raw;
};

class CrustaceanBlobReconciliation {
public:
	CrustaceanBlobReconciliation() : raw(crustacean_reconciliation_new()) {}

	void report(const KeyRangeRef& range, const UID& worker, CrustaceanBlobStamp stamp) {
		CrustaceanBlobId id = toCrustacean(worker);
		crustaceanThrow(crustacean_reconciliation_report(raw.get(), toCrustacean(range), &id, &stamp));
	}
	void settle(std::vector<GranuleHolding>& outdated, std::vector<GranuleSettlement>& settled) const {
		auto revoke = [&outdated](CrustaceanBlobItems<CrustaceanBlobHolding> holdings) {
			outdated.insert(outdated.end(), holdings.begin(), holdings.end());
		};
		auto settle = [&settled](CrustaceanBlobItems<CrustaceanBlobSettlement> settlements) {
			for (const CrustaceanBlobSettlement& settlement : settlements) {
				settled.push_back({ KeyRange(toRef(settlement.range)),
				                    toUID(settlement.worker),
				                    toUID(settlement.affinity),
				                    settlement.stamp.epoch });
			}
		};
		crustacean_reconciliation_settle(
		    raw.get(), toSink<CrustaceanBlobHolding>(revoke), toSink<CrustaceanBlobSettlement>(settle));
	}

private:
	struct Drop {
		void operator()(CrustaceanBlobRawReconciliation* raw) const { crustacean_reconciliation_drop(raw); }
	};
	std::unique_ptr<CrustaceanBlobRawReconciliation, Drop> raw;
};

class CrustaceanBlobExcavation {
public:
	void start(Version purgeVersion, bool force) {
		CrustaceanBlobPurge purge{ purgeVersion, force };
		raw.reset(crustacean_excavation_new(&purge));
	}
	void beginAt(const KeyRangeRef& range, Version startVersion) {
		CrustaceanBlobAncestor active{ toCrustacean(range), startVersion };
		crustacean_excavation_begin_at(raw.get(), &active);
	}
	bool wants() { return crustacean_excavation_wanted(raw.get(), &wanted); }
	Key wantedKey() const { return blobGranuleHistoryKeyFor(toRef(wanted.range), wanted.since); }
	void supply(const Optional<Value>& stored) {
		if (!stored.present()) {
			crustaceanThrow(crustacean_excavation_supply(raw.get(), nullptr));
			return;
		}
		GranuleHistory granule(toRef(wanted.range), wanted.since, decodeBlobGranuleHistoryValue(stored.get()));
		withRecord(granule, [this](const CrustaceanBlobRecord* record) {
			crustaceanThrow(crustacean_excavation_supply(raw.get(), record));
		});
	}
	size_t plan(std::vector<GranuleDeletion>& deletions, std::vector<GranuleTrim>& trims) const {
		size_t visited;
		auto remove = [&deletions](CrustaceanBlobItems<CrustaceanBlobRemoval> removals) {
			for (const CrustaceanBlobRemoval& removal : removals) {
				deletions.push_back({ toUID(removal.granule),
				                      KeyRange(toRef(removal.place.range)),
				                      removal.place.since,
				                      removal.mergedInto ? toUID(*removal.mergedInto) : Optional<UID>(),
				                      std::vector<size_t>(removal.after.begin(), removal.after.end()) });
			}
		};
		auto trim = [&trims](CrustaceanBlobItems<CrustaceanBlobTrim> given) {
			for (const CrustaceanBlobTrim& trim : given) {
				trims.push_back({ toUID(trim.granule), KeyRange(toRef(trim.range)) });
			}
		};
		crustaceanThrow(crustacean_excavation_plan(raw.get(),
		                                  &visited,
		                                  toSink<CrustaceanBlobRemoval>(remove),
		                                  toSink<CrustaceanBlobTrim>(trim)));
		return visited;
	}

private:
	struct Drop {
		void operator()(CrustaceanBlobRawExcavation* raw) const { crustacean_excavation_drop(raw); }
	};
	std::unique_ptr<CrustaceanBlobRawExcavation, Drop> raw;
	CrustaceanBlobAncestor wanted;
};

inline size_t gatherPurges(const RangeResult& intents, std::vector<GranulePurge>& purges) {
	std::vector<GranulePurge> asked;
	for (const KeyValueRef& row : intents) {
		auto [version, range, force] = decodeBlobGranulePurgeValue(row.value);
		asked.push_back({ range, version, force });
	}
	std::vector<CrustaceanBlobIntent> raw;
	for (const GranulePurge& purge : asked) {
		raw.push_back({ toCrustacean(purge.range), { purge.version, purge.force } });
	}
	auto collect = [&purges](CrustaceanBlobItems<CrustaceanBlobIntent> gathered) {
		for (const CrustaceanBlobIntent& intent : gathered) {
			purges.push_back({ KeyRange(toRef(intent.range)), intent.purge.until, intent.purge.everything != 0 });
		}
	};
	return crustacean_purges_gather(toItems(raw), toSink<CrustaceanBlobIntent>(collect));
}

inline Optional<CrustaceanBlobExpired> expiredFiles(const GranuleFiles& files, Version purgeVersion) {
	std::vector<Version> snapshots, deltas;
	for (const BlobFileIndex& file : files.snapshotFiles) {
		snapshots.push_back(file.version);
	}
	for (const BlobFileIndex& file : files.deltaFiles) {
		deltas.push_back(file.version);
	}
	CrustaceanBlobExpired expired;
	bool any = crustacean_expired_files(toItems(snapshots), toItems(deltas), purgeVersion, &expired);
	return any ? expired : Optional<CrustaceanBlobExpired>();
}

inline void downsampleSplit(const Standalone<VectorRef<KeyRef>>& splits, Standalone<VectorRef<KeyRef>>& out, int kept) {
	auto keep = [&splits, &out](CrustaceanBlobItems<size_t> chosen) {
		for (size_t index : chosen) {
			out.push_back(out.arena(), splits[index + 1]);
		}
	};
	crustaceanThrow(crustacean_split_thin_out(splits.size() - 2, kept, toSink<size_t>(keep)));
}
