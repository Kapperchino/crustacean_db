#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanMarks.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/StorageServerUtils.h"

struct CrustaceanMoves;
struct CrustaceanMove;
struct CrustaceanMoving;
struct StorageServer;

using CrustaceanUpdate = Standalone<VerUpdateRef>;

struct CrustaceanMovingRecord {
	CrustaceanProxyUid id;
	CrustaceanProxyUid movement;
	CrustaceanItems<CrustaceanSpan> ranges;
	int64_t created;
	int64_t watermark;
	uint32_t phase;
	CrustaceanItems<CheckpointMetaData*> checkpoints;
	double started;
};
struct CrustaceanRecentUpdate {
	const CrustaceanMoving* moving;
	const CrustaceanUpdate* update;
};
struct CrustaceanUpdatePage {
	int64_t version;
	size_t payload;
	size_t mutations;
	CrustaceanUpdate* contents;
};
struct CrustaceanHorizon {
	int64_t latest;
	int64_t durable;
};

extern "C" {
CrustaceanMoves* crustacean_moves_open();
void crustacean_moves_close(CrustaceanMoves*);
void crustacean_moves_clear(const CrustaceanMoves*);
const CrustaceanMove* crustacean_moves_find(const CrustaceanMoves*, CrustaceanProxyUid);
void crustacean_moves_recent(const CrustaceanMoves*, CrustaceanCollector<CrustaceanRecentUpdate>);
CrustaceanOutcome crustacean_moves_restore(StorageServer*, CrustaceanMovingRecord);
const CrustaceanMoving* crustacean_move_state(const CrustaceanMove*);
void crustacean_moving_describe(const CrustaceanMoving*, CrustaceanCollector<CrustaceanMovingRecord>);
CrustaceanOutcome crustacean_moving_affected(const CrustaceanMoving*,
                                             uint32_t clears,
                                             CrustaceanKey first,
                                             CrustaceanKey second,
                                             CrustaceanCollector<CrustaceanSpan>);
CrustaceanUpdate* crustacean_moving_admit(const CrustaceanMoving*, int64_t version);
void crustacean_moving_grow(const CrustaceanMoving*, size_t payload);
void crustacean_moving_spill(const CrustaceanMoving*, size_t limit, int64_t durable);
}

class CrustaceanMoveRegister : NonCopyable {
public:
	CrustaceanMoveRegister() : moves(crustacean_moves_open()) {}
	~CrustaceanMoveRegister() { crustacean_moves_close(moves); }
	void clear() { crustacean_moves_clear(moves); }

	CrustaceanMoves* const moves;
};

inline MoveInShardMetaData metaOf(const CrustaceanMoving* moving) {
	MoveInShardMetaData meta;
	crustacean_moving_describe(moving, { &meta, [](void* found, CrustaceanMovingRecord record) {
		                                    auto& meta = *static_cast<MoveInShardMetaData*>(found);
		                                    meta.id = toUid(record.id);
		                                    meta.dataMoveId = toUid(record.movement);
		                                    for (size_t i = 0; i < record.ranges.count; i++) {
			                                    const CrustaceanSpan& range = record.ranges.first[i];
			                                    meta.ranges.push_back(
			                                        KeyRangeRef(toRef(range.begin), toRef(range.end)));
		                                    }
		                                    meta.createVersion = record.created;
		                                    meta.highWatermark = record.watermark;
		                                    meta.phase = record.phase;
		                                    for (size_t i = 0; i < record.checkpoints.count; i++) {
			                                    meta.checkpoints.push_back(*record.checkpoints.first[i]);
		                                    }
		                                    meta.startTime = record.started;
	                                    } });
	return meta;
}

inline Severity moveSeverity() {
	return static_cast<Severity>(SERVER_KNOBS->PHYSICAL_SHARD_MOVE_LOG_SEVERITY);
}
