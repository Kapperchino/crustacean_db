#pragma once
#include "CrustaceanMovingUpdates.h"

extern "C" {
Standalone<VerUpdateRef>* crustacean_moving_update_open(int64_t version) {
	auto update = new Standalone<VerUpdateRef>();
	update->version = version;
	update->isPrivateData = false;
	return update;
}
void crustacean_moving_update_close(Standalone<VerUpdateRef>* update) {
	delete update;
}
int32_t crustacean_moving_updates_severity() {
	return SERVER_KNOBS->PHYSICAL_SHARD_MOVE_LOG_SEVERITY;
}
CrustaceanSpan crustacean_moving_updates_keys(MoveInUpdates* self, int64_t begin, int64_t end) {
	self->loading = KeyRangeRef(persistUpdatesKey(self->id, begin), persistUpdatesKey(self->id, end));
	return { toCrustacean(self->loading.begin), toCrustacean(self->loading.end) };
}
CrustaceanOperation* crustacean_moving_updates_read(MoveInUpdates* self, CrustaceanSpan keys) {
	return awaited(map(self->store->readRange(KeyRangeRef(toRef(keys.begin), toRef(keys.end)),
	                                          SERVER_KNOBS->FETCH_SHARD_UPDATES_BYTE_LIMIT,
	                                          SERVER_KNOBS->FETCH_SHARD_UPDATES_BYTE_LIMIT),
	                   [self](RangeResult const& found) {
		                   self->loaded = found;
		                   return Void();
	                   }));
}
CrustaceanOutcome crustacean_moving_updates_loaded(MoveInUpdates* self,
                                                   CrustaceanCollector<CrustaceanUpdatePage> pages) {
	return attempted([&] {
		const RangeResult loaded = std::exchange(self->loaded, RangeResult());
		for (const auto& row : loaded) {
			const Version version = decodePersistUpdateVersion(row.key.removePrefix(self->range.begin));
			auto update = std::make_unique<Standalone<VerUpdateRef>>(
			    BinaryReader::fromStringRef<Standalone<VerUpdateRef>>(row.value, IncludeVersion()));
			ASSERT(version == update->version);
			const size_t payload = update->expectedSize(), mutations = update->mutations.size();
			pages({ version, payload, mutations, update.release() });
		}
		return int(!loaded.more);
	});
}
void crustacean_moving_updates_run(MoveInUpdates* self, CrustaceanMovingUpdates* queue, int64_t begin, int64_t end) {
	self->loadFuture = CrustaceanActor<Void>::run([=](CrustaceanCompletion completion) {
		return crustacean_moving_updates_load(queue, begin, end, completion);
	});
}
}

MoveInUpdates::MoveInUpdates(UID id,
                             Version version,
                             struct StorageServer* data,
                             IKeyValueStore* store,
                             MoveInUpdatesSpilled spilled)
  : id(id), data(data), store(store), range(persistUpdatesKeyRange(id)) {
	const uint64_t shard[2] = { id.first(), id.second() };
	queue = crustacean_moving_updates_create(this, shard, version, bool(spilled));
	if (spilled) {
		crustacean_moving_updates_start(queue, version + 1, data->version.get() + 1);
	}
}

std::vector<Standalone<VerUpdateRef>> MoveInUpdates::next(const int byteLimit) {
	std::vector<Standalone<VerUpdateRef>> updates;
	const CrustaceanOutcome delivered = crustacean_moving_updates_next(
	    queue, byteLimit, { data->version.get(), data->durableVersion.get() }, copyingInto(updates));
	if (delivered.state == CrustaceanState::Failed) {
		throw toError(delivered);
	}
	return updates;
}

void MoveInUpdates::addMutation(Version version,
                                bool fromFetch,
                                MutationRef const& mutation,
                                MutationRefAndCipherKeys const& encryptedMutation,
                                bool allowSpill) {
	if (Standalone<VerUpdateRef>* last = crustacean_moving_updates_admit(queue, version)) {
		last->mutations.push_back_deep(last->arena(), mutation);
		crustacean_moving_updates_grow(queue, sizeof(MutationRef) + mutation.expectedSize());
		TraceEvent(SevDebug, "MoveInUpdatesAddMutation", id).detail("Version", version).detail("Mutation", mutation);
		if (allowSpill) {
			crustacean_moving_updates_spill(
			    queue, SERVER_KNOBS->FETCH_SHARD_BUFFER_BYTE_LIMIT, data->durableVersion.get());
		}
	}
}
