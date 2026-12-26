#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanMetadata.h"

struct MoveInUpdates;
struct CrustaceanMovingUpdates;

struct CrustaceanUpdatePage {
	int64_t version;
	size_t payload;
	size_t mutations;
	Standalone<VerUpdateRef>* contents;
};
struct CrustaceanUpdateHorizon {
	int64_t latest;
	int64_t durable;
};

extern "C" {
CrustaceanMovingUpdates* crustacean_moving_updates_create(MoveInUpdates*,
                                                          const uint64_t shard[2],
                                                          int64_t delivered,
                                                          uint32_t spilled);
void crustacean_moving_updates_destroy(CrustaceanMovingUpdates*);
void crustacean_moving_updates_abandon(CrustaceanMovingUpdates*);
uint32_t crustacean_moving_updates_has_next(const CrustaceanMovingUpdates*);
void crustacean_moving_updates_recent(const CrustaceanMovingUpdates*,
                                      CrustaceanCollector<const Standalone<VerUpdateRef>*>);
Standalone<VerUpdateRef>* crustacean_moving_updates_admit(CrustaceanMovingUpdates*, int64_t version);
void crustacean_moving_updates_grow(CrustaceanMovingUpdates*, size_t payload);
void crustacean_moving_updates_spill(CrustaceanMovingUpdates*, size_t limit, int64_t durable);
CrustaceanOutcome crustacean_moving_updates_next(CrustaceanMovingUpdates*,
                                                 size_t limit,
                                                 CrustaceanUpdateHorizon,
                                                 CrustaceanCollector<const Standalone<VerUpdateRef>*>);
void crustacean_moving_updates_start(CrustaceanMovingUpdates*, int64_t begin, int64_t end);
uint64_t crustacean_moving_updates_load(CrustaceanMovingUpdates*, int64_t begin, int64_t end, CrustaceanCompletion);
}

struct MoveInUpdates {
	MoveInUpdates(UID id, Version version, struct StorageServer* data, IKeyValueStore* store, MoveInUpdatesSpilled spilled);
	~MoveInUpdates() {
		loadFuture = Future<Void>();
		crustacean_moving_updates_destroy(queue);
	}

	void addMutation(Version version,
	                 bool fromFetch,
	                 MutationRef const& mutation,
	                 MutationRefAndCipherKeys const& encryptedMutation,
	                 bool allowSpill);
	void abandon() { crustacean_moving_updates_abandon(queue); }
	bool hasNext() const { return crustacean_moving_updates_has_next(queue); }
	std::vector<Standalone<VerUpdateRef>> next(const int byteLimit);
	std::vector<Standalone<VerUpdateRef>> getUpdatesQueue() const {
		std::vector<Standalone<VerUpdateRef>> recent;
		crustacean_moving_updates_recent(queue, copyingInto(recent));
		return recent;
	}

	UID id;
	struct StorageServer* data;
	IKeyValueStore* store;
	KeyRange range;
	KeyRange loading;
	RangeResult loaded;
	Future<Void> loadFuture;
	CrustaceanMovingUpdates* queue;

private:
	static CrustaceanCollector<const Standalone<VerUpdateRef>*> copyingInto(
	    std::vector<Standalone<VerUpdateRef>>& copies) {
		return { &copies, [](void* copies, const Standalone<VerUpdateRef>* update) {
			        static_cast<std::vector<Standalone<VerUpdateRef>>*>(copies)->push_back(*update);
		        } };
	}
};
