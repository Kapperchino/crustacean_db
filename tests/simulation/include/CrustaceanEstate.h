#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "CrustaceanStorageMoves.h"
#include "CrustaceanStorageSelector.h"
#include "fdbclient/StorageServerShard.h"

enum class CrustaceanShardTenure : uint32_t {
	Unassigned,
	Readable,
	Adding,
	AddedButUnread,
	MovingIn,
	MovedButUnread,
	MovedIn
};
struct CrustaceanShardDescription {
	uint32_t state, isNamed;
};
extern "C" CrustaceanShardDescription crustacean_shard_describe(CrustaceanShardTenure);

struct CrustaceanEstate;
struct CrustaceanArrival;
enum class CrustaceanArrivalPhase : uint32_t { AwaitsPrevious, Fetching, FetchingFeeds, Waiting };
struct CrustaceanShard {
	CrustaceanSpan range;
	CrustaceanSpan keys;
	uint32_t holding;
	uint64_t changed;
	uint64_t shard;
	uint64_t desired;
	int64_t version;
	const CrustaceanArrival* arrival;
	uint32_t phase;
	int64_t fetched;
	uint32_t isCopied;
	const CrustaceanMove* moving;
	CrustaceanProxyUid movedBy;
};

extern "C" {
const CrustaceanArrival* crustacean_arrival_begin(StorageServer*, CrustaceanSpan);
CrustaceanOutcome crustacean_arrival_withhold(const CrustaceanArrival*, int64_t version);
CrustaceanEstate* crustacean_estate_open(uint64_t first, uint64_t second);
void crustacean_estate_close(CrustaceanEstate*);
uint64_t crustacean_estate_changes(const CrustaceanEstate*);
void crustacean_estate_at(const CrustaceanEstate*, CrustaceanKey, CrustaceanCollector<CrustaceanShard>);
CrustaceanOutcome crustacean_estate_within(const CrustaceanEstate*,
                                           CrustaceanSpan,
                                           CrustaceanCollector<CrustaceanShard>);
void crustacean_estate_all(const CrustaceanEstate*, CrustaceanCollector<CrustaceanShard>);
int32_t crustacean_estate_is_readable(const CrustaceanEstate*, CrustaceanSpan);
int32_t crustacean_estate_has_kept(const CrustaceanEstate*, CrustaceanSpan, uint64_t since);
CrustaceanOutcome crustacean_estate_served_around(const CrustaceanEstate*,
                                                  CrustaceanStorageSelector,
                                                  CrustaceanCollector<CrustaceanSpan>);
CrustaceanOutcome crustacean_estate_place(const CrustaceanEstate*, int32_t aware, CrustaceanShard);
CrustaceanOutcome crustacean_estate_merge(const CrustaceanEstate*, int32_t aware, int32_t byDeed, CrustaceanSpan);
int32_t crustacean_estate_holds(const CrustaceanEstate*, CrustaceanKey);
int32_t crustacean_estate_is_occupied(const CrustaceanEstate*, uint64_t desired);
}

inline CrustaceanSpan toEstateSpan(KeyRangeRef range) {
	return { toCrustacean(range.begin), toCrustacean(range.end) };
}

struct ShardInfo {
	enum Holding : uint32_t { Unassigned, Arriving, MovingIn, Readable };

	KeyRangeRef range;
	KeyRangeRef keys;
	Holding holding = Unassigned;
	const CrustaceanArrival* arrival = nullptr;
	CrustaceanArrivalPhase phase = CrustaceanArrivalPhase::AwaitsPrevious;
	MoveInPhase movePhase = MoveInPhase::Pending;
	Version fetched = invalidVersion;
	bool isCopied = false;
	const CrustaceanMove* moving = nullptr;
	UID movedBy;
	uint64_t changeCounter = 0;
	uint64_t shardId = 0;
	uint64_t desiredShardId = 0;
	Version version = 0;

	ShardInfo(KeyRangeRef keys, Holding holding) : range(keys), keys(keys), holding(holding) {}
	explicit ShardInfo(CrustaceanShard const& shard)
	  : range(toRef(shard.range.begin), toRef(shard.range.end)),
	    keys(toRef(shard.keys.begin), toRef(shard.keys.end)), holding(Holding(shard.holding)),
	    arrival(shard.arrival), phase(CrustaceanArrivalPhase(shard.phase)), movePhase(MoveInPhase(shard.phase)), fetched(shard.fetched), isCopied(shard.isCopied), changeCounter(shard.changed), shardId(shard.shard), desiredShardId(shard.desired),
	    version(shard.version), moving(shard.moving), movedBy(toUid(shard.movedBy)) {}

	static ShardInfo newNotAssigned(KeyRangeRef keys) { return ShardInfo(keys, Unassigned); }
	static ShardInfo newReadWrite(KeyRangeRef keys, StorageServer*) { return ShardInfo(keys, Readable); }
	static ShardInfo newAdding(StorageServer* data, KeyRangeRef keys) {
		ShardInfo shard(keys, Arriving);
		shard.arrival = crustacean_arrival_begin(data, toEstateSpan(keys));
		return shard;
	}
	static ShardInfo newShard(StorageServer* data, const StorageServerShard& shard);

	void populateShard(const StorageServerShard& shard) {
		version = shard.version;
		shardId = shard.id;
		desiredShardId = shard.desiredId;
	}
	CrustaceanShard toShard() const {
		CrustaceanShard shard{ toEstateSpan(range), toEstateSpan(keys), holding, 0, shardId, desiredShardId, version };
		shard.arrival = arrival;
		shard.moving = moving;
		return shard;
	}


	bool isReadable() const { return holding == Readable; }
	bool isArriving() const { return holding == Arriving; }
	bool isMovingIn() const { return holding == MovingIn; }
	bool assigned() const { return holding != Unassigned; }
	bool notAssigned() const { return !assigned(); }
	bool isInVersionedData() const {
		return isReadable() || (isArriving() && phase >= CrustaceanArrivalPhase::FetchingFeeds) ||
		       (isMovingIn() && movePhase >= MoveInPhase::ApplyingUpdates);
	}
	bool isReadWritePending() const {
		return isReadable() || (isArriving() && phase == CrustaceanArrivalPhase::Waiting) ||
		       (isMovingIn() && (movePhase == MoveInPhase::ReadWritePending || movePhase == MoveInPhase::Complete));
	}
	bool isFetched() const {
		return isReadable() || ((isArriving() || isMovingIn()) && isCopied);
	}
	CrustaceanShardTenure tenure() const {
		return isReadable()                                ? CrustaceanShardTenure::Readable
		       : notAssigned()                             ? CrustaceanShardTenure::Unassigned
		       : isArriving() && isReadWritePending()      ? CrustaceanShardTenure::AddedButUnread
		       : isArriving()                              ? CrustaceanShardTenure::Adding
		       : movePhase == MoveInPhase::ReadWritePending ? CrustaceanShardTenure::MovedButUnread
		       : movePhase == MoveInPhase::Complete         ? CrustaceanShardTenure::MovedIn
		                                                   : CrustaceanShardTenure::MovingIn;
	}
	StorageServerShard toStorageServerShard() const {
		const CrustaceanShardDescription description = crustacean_shard_describe(tenure());
		return StorageServerShard(keys,
		                          version,
		                          shardId,
		                          desiredShardId,
		                          StorageServerShard::ShardState(description.state),
		                          description.isNamed ? movedBy : Optional<UID>());
	}
	std::string debugDescribeState() const {
		return isMovingIn()    ? metaOf(crustacean_move_state(moving)).toString()
		       : isReadable()  ? "ReadWrite"
		       : notAssigned() ? "NotAssigned"
		       : isReadWritePending() ? "AddingTransferred"
		                                          : "AddingFetchingCF";
	}
	void addMutation(StorageServer* data,
	                 Version version,
	                 bool fromFetch,
	                 MutationRef const& mutation,
	                 MutationRefAndCipherKeys const& encryptedMutation);

};

class CrustaceanShards : NonCopyable {
public:
	CrustaceanShards() : estate(crustacean_estate_open(0, 0)) {}
	~CrustaceanShards() { crustacean_estate_close(estate); }

	uint64_t changes() const { return crustacean_estate_changes(estate); }
	ShardInfo at(KeyRef key) const {
		return gathered([&](auto found) { crustacean_estate_at(estate, toCrustacean(key), found); }).at(0);
	}
	std::vector<ShardInfo> within(KeyRangeRef range) const {
		return gathered([&](auto found) { demand(crustacean_estate_within(estate, toEstateSpan(range), found)); });
	}
	std::vector<ShardInfo> all() const {
		return gathered([&](auto found) { crustacean_estate_all(estate, found); });
	}
	bool isReadable(KeyRangeRef range) const { return crustacean_estate_is_readable(estate, toEstateSpan(range)); }
	bool hasKept(KeyRangeRef range, uint64_t since) const {
		return crustacean_estate_has_kept(estate, toEstateSpan(range), since);
	}
	KeyRange servedAround(KeySelectorRef const& start) const {
		KeyRange served;
		demand(crustacean_estate_served_around(
		    estate,
		    { toCrustacean(start.getKey()), start.offset, start.orEqual },
		    { &served, [](void* served, CrustaceanSpan span) {
			     *static_cast<KeyRange*>(served) = KeyRangeRef(toRef(span.begin), toRef(span.end));
		     } }));
		return served;
	}
	void place(ShardInfo const& shard, bool aware) {
		demand(crustacean_estate_place(estate, aware, shard.toShard()));
	}
	void merge(KeyRangeRef range, bool aware, bool byDeed) {
		demand(crustacean_estate_merge(estate, aware, byDeed, toEstateSpan(range)));
	}
	bool holds(KeyRef key) const { return crustacean_estate_holds(estate, toCrustacean(key)); }
	bool isOccupied(uint64_t desired) const { return crustacean_estate_is_occupied(estate, desired); }

	CrustaceanEstate* const estate;

private:
	template <class Gather>
	static std::vector<ShardInfo> gathered(Gather gather) {
		std::vector<ShardInfo> shards;
		gather(CrustaceanCollector<CrustaceanShard>{ &shards, [](void* shards, CrustaceanShard shard) {
			                                            static_cast<std::vector<ShardInfo>*>(shards)->emplace_back(shard);
		                                            } });
		return shards;
	}
};
