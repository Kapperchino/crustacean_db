#include "CrustaceanMoves.h"
#include "fdbclient/KeyBackedTypes.actor.h"
#include "fdbclient/ManagementAPI.actor.h"
#include "fdbclient/StorageCheckpoint.h"
#include "fdbclient/SystemData.h"
#include "fdbserver/Knobs.h"

static uint64_t encode(const GetShardStateReply& reply) {
	return reply.first;
}
static uint64_t encode(const ErrorOr<GetShardStateReply>& reply) {
	return reply.present() ? reply.get().first : invalidVersion;
}

#include "flow/genericactors.actor.h"

struct CrustaceanMoveSpans {
	const CrustaceanSpan* first;
	size_t count;
};
struct CrustaceanMoveRecord {
	CrustaceanId id;
	int64_t version;
	CrustaceanMoveSpans ranges;
	CrustaceanMoveIds sources;
	CrustaceanMoveIds destinations;
	CrustaceanMoveIds checkpoints;
	int32_t priority;
	int32_t phase;
	int32_t mode;
};
struct CrustaceanMoveCheckpoint {
	CrustaceanId id;
	CrustaceanId mover;
	CrustaceanSpan keys;
	CrustaceanMoveIds sources;
};
struct CrustaceanRetired {
	CrustaceanId id;
	Standalone<StringRef>* value;
	Standalone<StringRef>* description;
};
struct CrustaceanEntry {
	Standalone<StringRef>* key;
	Standalone<StringRef>* value;
};

static_assert(sizeof(CrustaceanLease) == sizeof(MoveKeysLock));

namespace {

using Text = Standalone<StringRef>;
using TwinMap = KeyBackedMap<UID, UID>;
using MetadataMap = KeyBackedObjectMap<UID, StorageMetadataType, decltype(IncludeVersion())>;

std::set<UID> toIdSet(const CrustaceanMoveIds& ids) {
	return std::set<UID>(ids.first, ids.first + ids.count);
}
CrustaceanEntry toEntry(const Text& key, const Text& value) {
	return { new Text(key), new Text(value) };
}
MetadataMap metadataMap() {
	return MetadataMap(serverMetadataKeys.begin, IncludeVersion());
}

CrustaceanMover* openMover(const Database& cx, const MoveKeysParams& params) {
	auto mover = openMover(cx, params.relocationIntervalId, params.ddEnabledState);
	mover->locks[0] = params.startMoveKeysParallelismLock;
	mover->locks[1] = params.finishMoveKeysParallelismLock;
	mover->complete = params.dataMovementComplete;
	return mover;
}

KeyRange movedKeys(const MoveKeysParams& params) {
	if (!SERVER_KNOBS->SHARD_ENCODE_LOCATION_METADATA) {
		return params.keys.get();
	}
	ASSERT(params.ranges.get().size() == 1);
	return params.ranges.get().front();
}

using Begin = uint64_t (*)(CrustaceanMover*, const CrustaceanBooking*, CrustaceanCompletion);

Future<Void> begin(Begin start, CrustaceanMover* mover, const MoveKeysParams& params) {
	KeyRange keys = movedKeys(params);
	CrustaceanBooking booking = { toCrustacean(params.dataMoveId),
		                          toCrustacean(keys),
		                          toCrustacean(params.destinationTeam),
		                          toCrustacean(params.healthyDestinations),
		                          toCrustacean(params.lock),
		                          params.hasRemote,
		                          bool(params.cancelConflictingDataMoves) };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion c) { return start(mover, &booking, c); });
}

using Lend = uint64_t (*)(CrustaceanMover*, CrustaceanLease*, CrustaceanCompletion);

Future<MoveKeysLock> borrow(Lend lend, CrustaceanMover* mover) {
	auto lease = std::make_shared<CrustaceanLease>();
	Future<Void> lent =
	    CrustaceanActor<Void>::run([&](CrustaceanCompletion c) { return lend(mover, lease.get(), c); });
	return map(lent, [lease](const Void&) { return toMoveKeysLock(*lease); });
}

class KeyList {
public:
	void add(const std::string& key) { keys.push_back(Key(key)); }
	std::vector<CrustaceanKey> view() const {
		std::vector<CrustaceanKey> raw;
		for (const auto& key : keys) {
			raw.push_back(toCrustacean(key));
		}
		return raw;
	}

private:
	std::vector<Key> keys;
};

void addBans(KeyList& bans, const NetworkAddress& address) {
	AddressExclusion process(address.ip, address.port), machine(address.ip);
	bans.add(encodeExcludedServersKey(process));
	bans.add(encodeExcludedServersKey(machine));
	bans.add(encodeFailedServersKey(process));
	bans.add(encodeFailedServersKey(machine));
}

Key datacenterOf(const StorageServerInterface& server) {
	return tagLocalityListKeyFor(server.locality.dcId()).removePrefix(tagLocalityListKeys.begin);
}

struct Founder {
	Founder(const StorageServerInterface& server, const StorageMetadataType& metadata)
	  : id(server.id()), datacenter(datacenterOf(server)), listing(serverListValue(server)) {
		entries.emplace_back(metadataMap().packKey(id), metadataMap().packValue(metadata));
		if (SERVER_KNOBS->TSS_HACK_IDENTITY_MAPPING) {
			TraceEvent(SevError, "TSSIdentityMappingEnabled").log();
			Key packed = TupleCodec<UID>::pack(id);
			entries.emplace_back(packed.withPrefix(tssMappingKeys.begin), packed);
		}
		for (const auto& [key, value] : entries) {
			pairs.push_back({ toCrustacean(key), toCrustacean(value) });
		}
	}

	CrustaceanFounder view() const {
		return { toCrustacean(id),
			     toCrustacean(datacenter),
			     toCrustacean(listing),
			     { pairs.data(), pairs.size() } };
	}

	UID id;
	Key datacenter;
	Value listing;
	std::vector<std::pair<Key, Value>> entries;
	std::vector<CrustaceanPair> pairs;
};

struct Seeding {
	Arena& arena;
	CommitTransactionRef& tr;
};

void writeSeed(void* context, CrustaceanPair write) {
	auto seeding = static_cast<Seeding*>(context);
	seeding->tr.set(seeding->arena, toRef(write.key), toRef(write.value));
}

} // namespace

extern "C" {

CrustaceanId crustacean_interval_id() {
	return toCrustacean(nondeterministicRandom()->randomUniqueID());
}
void crustacean_mover_close(CrustaceanMover* mover) {
	delete mover;
}
CrustaceanId crustacean_mover_id(CrustaceanMover* mover) {
	return toCrustacean(mover->id);
}
CrustaceanMoveRules crustacean_mover_rules() {
	CrustaceanMoveRules rules = {};
	rules.tagged = CLIENT_KNOBS->TAG_ENCODE_KEY_SERVERS;
	rules.rangeRows = SERVER_KNOBS->MOVE_KEYS_KRM_LIMIT;
	rules.rangeBytes = SERVER_KNOBS->MOVE_KEYS_KRM_LIMIT_BYTES;
	rules.shardRows = SERVER_KNOBS->MOVE_SHARD_KRM_ROW_LIMIT;
	rules.shardBytes = SERVER_KNOBS->MOVE_SHARD_KRM_BYTE_LIMIT;
	rules.auditRows = CLIENT_KNOBS->KRM_GET_RANGE_LIMIT;
	rules.auditBytes = CLIENT_KNOBS->KRM_GET_RANGE_LIMIT_BYTES;
	rules.auditRetries = SERVER_KNOBS->AUDIT_DATAMOVE_POST_CHECK_RETRY_COUNT_MAX;
	rules.auditsBefore = SERVER_KNOBS->AUDIT_DATAMOVE_PRE_CHECK;
	rules.auditsAfter = SERVER_KNOBS->AUDIT_DATAMOVE_POST_CHECK;
	rules.encodedLocations = SERVER_KNOBS->SHARD_ENCODE_LOCATION_METADATA;
	rules.addedSources = SERVER_KNOBS->MAX_ADDED_SOURCES_MULTIPLIER;
	rules.readyPause = SERVER_KNOBS->SHARD_READY_DELAY;
	rules.readyTimeout = SERVER_KNOBS->SERVER_READY_QUORUM_TIMEOUT;
	rules.twinPatience = SERVER_KNOBS->DD_WAIT_TSS_DATA_MOVE_DELAY;
	rules.removalPause = SERVER_KNOBS->REMOVE_RETRY_DELAY;
	rules.tagSkips = SERVER_KNOBS->MAX_SKIP_TAGS;
	rules.mirroredTwins = SERVER_KNOBS->TSS_HACK_IDENTITY_MAPPING;
	rules.sourceRows = SERVER_KNOBS->DD_QUEUE_MAX_KEY_SERVERS;
	rules.enabledPause = SERVER_KNOBS->DD_ENABLED_CHECK_DELAY;
	rules.leasePause = SERVER_KNOBS->MOVEKEYS_LOCK_POLLING_DELAY;
	rules.moveSeverity = SERVER_KNOBS->PHYSICAL_SHARD_MOVE_LOG_SEVERITY;
	return rules;
}
DatabaseContext* crustacean_mover_database(CrustaceanMover* mover) {
	return mover->cx.getPtr();
}
int32_t crustacean_mover_enabled(CrustaceanMover* mover) {
	return mover->ddEnabledState->isDDEnabled();
}
CrustaceanOperation* crustacean_mover_take(CrustaceanMover* mover, int32_t stage) {
	return toOperation(mover->locks[stage]->take(TaskPriority::DataDistributionLaunch));
}
void crustacean_mover_release(CrustaceanMover* mover, int32_t stage) {
	mover->locks[stage]->release();
}
CrustaceanOperation* crustacean_mover_load_twins(CrustaceanMover* mover, CrustaceanMoveTransaction* transaction) {
	return toOperation(transaction->readTwins(mover->twins));
}
StorageServerInterface* crustacean_mover_twin(CrustaceanMover* mover, CrustaceanId server) {
	auto twin = mover->twins->find(toId(server));
	return twin == mover->twins->end() ? nullptr : new StorageServerInterface(twin->second);
}
void crustacean_mover_announce(CrustaceanMover* mover) {
	if (!mover->complete.isSet()) {
		mover->complete.send(Void());
	}
}
CrustaceanOperation* crustacean_mover_halt(CrustaceanMover* mover) {
	return toOperation(setDDMode(mover->cx, 2));
}
void crustacean_mover_enlist(CrustaceanMover* mover, CrustaceanWork* work) {
	mover->helpers.send(
	    CrustaceanActor<Void>::run([&](CrustaceanCompletion c) { return crustacean_move_work_start(work, c); }));
}

CrustaceanOutcome crustacean_server_open(CrustaceanKey listing) {
	return attempted([&] { return new StorageServerInterface(decodeServerListValue(toRef(listing))); });
}
void crustacean_server_close(StorageServerInterface* server) {
	delete server;
}
CrustaceanId crustacean_server_id(StorageServerInterface* server) {
	return toCrustacean(server->id());
}
CrustaceanOperation* crustacean_server_shard_version(StorageServerInterface* server,
                                                     CrustaceanSpan keys,
                                                     int32_t readiness) {
	GetShardStateRequest request(KeyRange(toRef(keys)), GetShardStateRequest::waitMode(readiness));
	return toOperation(server->getShardState.getReply(request, TaskPriority::MoveKeys));
}
CrustaceanOperation* crustacean_server_probe(StorageServerInterface* server, CrustaceanSpan keys) {
	GetShardStateRequest request(KeyRange(toRef(keys)), GetShardStateRequest::NO_WAIT);
	return toOperation(server->getShardState.getReplyUnlessFailedFor(
	    request, SERVER_KNOBS->SERVER_READY_QUORUM_INTERVAL, 0, TaskPriority::MoveKeys));
}

Standalone<StringRef>* crustacean_record_encode(const CrustaceanMoveRecord* record) {
	DataMoveMetaData dataMove(toId(record->id));
	dataMove.version = record->version;
	for (size_t i = 0; i < record->ranges.count; i++) {
		dataMove.ranges.push_back(KeyRange(toRef(record->ranges.first[i])));
	}
	dataMove.priority = record->priority;
	dataMove.src = toIdSet(record->sources);
	dataMove.dest = toIdSet(record->destinations);
	dataMove.checkpoints = toIdSet(record->checkpoints);
	dataMove.phase = record->phase;
	dataMove.mode = record->mode;
	return new Text(dataMoveValue(dataMove));
}
CrustaceanOutcome crustacean_record_decode(CrustaceanKey value,
                                           void* context,
                                           void (*visit)(void* context, const CrustaceanMoveRecord*)) {
	DataMoveMetaData dataMove;
	const CrustaceanOutcome decoded = attempted([&] { dataMove = decodeDataMoveValue(toRef(value)); });
	if (decoded.state == CrustaceanState::Failed) {
		return decoded;
	}
	std::vector<CrustaceanSpan> ranges;
	for (const auto& range : dataMove.ranges) {
		ranges.push_back(toCrustacean(range));
	}
	std::vector<UID> sources(dataMove.src.begin(), dataMove.src.end());
	std::vector<UID> destinations(dataMove.dest.begin(), dataMove.dest.end());
	std::vector<UID> checkpoints(dataMove.checkpoints.begin(), dataMove.checkpoints.end());
	CrustaceanMoveRecord record = { toCrustacean(dataMove.id),
		                        dataMove.version,
		                        { ranges.data(), ranges.size() },
		                        toCrustacean(sources),
		                        toCrustacean(destinations),
		                        toCrustacean(checkpoints),
		                        dataMove.priority,
		                        dataMove.phase,
		                        dataMove.mode };
	visit(context, &record);
	return decoded;
}
Standalone<StringRef>* crustacean_checkpoint_encode(const CrustaceanMoveCheckpoint* checkpoint) {
	CheckpointMetaData metadata(std::vector<KeyRange>{ KeyRange(toRef(checkpoint->keys)) },
	                            DataMoveRocksCF,
	                            toIds(checkpoint->sources),
	                            toId(checkpoint->id),
	                            toId(checkpoint->mover));
	return new Text(checkpointValue(metadata));
}
CrustaceanOutcome crustacean_checkpoint_retire(CrustaceanKey value, CrustaceanRetired* retired) {
	return attempted([&] {
		CheckpointMetaData checkpoint = decodeCheckpointValue(toRef(value));
		checkpoint.setState(CheckpointMetaData::Deleting);
		*retired = { toCrustacean(checkpoint.checkpointID),
			         new Text(checkpointValue(checkpoint)),
			         new Text(StringRef(checkpoint.toString())) };
	});
}
CrustaceanEntry crustacean_twin_entry(CrustaceanId server, CrustaceanId twin) {
	return toEntry(TwinMap(tssMappingKeys.begin).packKey(toId(server)), TupleCodec<UID>::pack(toId(twin)));
}
CrustaceanEntry crustacean_metadata_entry(CrustaceanId server) {
	StorageMetadataType metadata(StorageMetadataType::currentTime());
	return toEntry(metadataMap().packKey(toId(server)), metadataMap().packValue(metadata));
}
Text* crustacean_metadata_key(CrustaceanId server) {
	return new Text(metadataMap().packKey(toId(server)));
}
void crustacean_hashed_order(CrustaceanMoveIds servers, void* context, void (*visit)(void* context, CrustaceanId)) {
	std::unordered_set<UID> hashed(servers.first, servers.first + servers.count);
	for (const UID& server : hashed) {
		visit(context, toCrustacean(server));
	}
}
}

Future<MoveKeysLock> readMoveKeysLock(Database const& cx) {
	return borrow(crustacean_lease_read, openMover(cx, UID()));
}
Future<MoveKeysLock> takeMoveKeysLock(Database const& cx, UID const& ddId) {
	return borrow(crustacean_lease_take, openMover(cx, ddId));
}
Future<Void> checkMoveKeysLockReadOnly(Transaction* tr, MoveKeysLock lock, const DDEnabledState* ddEnabledState) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion c) {
		return crustacean_lease_check(
		    openMover(tr->getDatabase(), UID(), ddEnabledState), toCrustacean(tr), toCrustacean(lock), c);
	});
}

Future<Void> rawStartMovement(Database occ,
                              const MoveKeysParams& params,
                              std::map<UID, StorageServerInterface>& tssMapping) {
	auto mover = openMover(occ, params);
	mover->twins = &tssMapping;
	return begin(crustacean_move_start, mover, params);
}
Future<Void> rawFinishMovement(Database occ,
                               const MoveKeysParams& params,
                               const std::map<UID, StorageServerInterface>& tssMapping) {
	auto mover = openMover(occ, params);
	mover->ownTwins = tssMapping;
	return begin(crustacean_move_finish, mover, params);
}
Future<Void> moveKeys(Database const& occ, MoveKeysParams const& params) {
	MoveKeysParams sorted = params;
	std::sort(sorted.destinationTeam.begin(), sorted.destinationTeam.end());
	return begin(crustacean_move_transfer, openMover(occ, sorted), sorted);
}

Future<Void> cleanUpDataMove(Database const& occ,
                             UID const& dataMoveId,
                             MoveKeysLock const& lock,
                             FlowLock* const& cleanUpDataMoveParallelismLock,
                             KeyRange const& range,
                             const DDEnabledState* const& ddEnabledState,
                             Optional<PromiseStream<Future<Void>>> const& addCleanUpDataMoveActor) {
	auto mover = openMover(occ, dataMoveId, ddEnabledState);
	mover->locks[2] = cleanUpDataMoveParallelismLock;
	if (addCleanUpDataMoveActor.present()) {
		mover->helpers = addCleanUpDataMoveActor.get();
	}
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion c) {
		return crustacean_move_clean_up(mover,
		                                toCrustacean(dataMoveId),
		                                toCrustacean(range),
		                                toCrustacean(lock),
		                                addCleanUpDataMoveActor.present(),
		                                c);
	});
}

Future<std::pair<Version, Tag>> addStorageServer(Database const& cx, StorageServerInterface const& server) {
	KeyList bans, bansByPlace;
	addBans(bans, server.address());
	if (server.secondaryAddress().present()) {
		addBans(bans, server.secondaryAddress().get());
	}
	for (const auto& [name, value] : server.locality.getAllData()) {
		bansByPlace.add(
		    encodeExcludedLocalityKey(LocalityData::ExcludeLocalityPrefix.toString() + name + ":" + value));
	}
	Key datacenter = datacenterOf(server);
	Value listing = serverListValue(server);
	std::vector<CrustaceanKey> banned = bans.view(), bannedPlaces = bansByPlace.view();
	CrustaceanRecruit recruit = { toCrustacean(server.id()),
		                          toCrustacean(server.isTss() ? server.tssPairID.get() : UID()),
		                          toCrustacean(datacenter),
		                          { banned.data(), banned.size() },
		                          { bannedPlaces.data(), bannedPlaces.size() },
		                          toCrustacean(listing) };
	auto enrolled = std::make_shared<CrustaceanEnrolled>();
	Future<Void> added = CrustaceanActor<Void>::run([&](CrustaceanCompletion c) {
		return crustacean_server_enroll(openMover(cx, server.id()), &recruit, enrolled.get(), c);
	});
	return map(added, [enrolled](const Void&) {
		return std::make_pair(Version(enrolled->version), Tag(enrolled->locality, enrolled->tag));
	});
}

Future<bool> canRemoveStorageServer(Reference<ReadYourWritesTransaction> const& tr, UID const& serverID) {
	return CrustaceanActor<bool>::run([&](CrustaceanCompletion c) {
		return crustacean_server_vacancy(toCrustacean(tr), toCrustacean(serverID), c);
	});
}

Future<Void> removeStorageServer(Database const& cx,
                                 UID const& serverID,
                                 Optional<UID> const& tssPairID,
                                 MoveKeysLock const& lock,
                                 const DDEnabledState* const& ddEnabledState) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion c) {
		return crustacean_server_dismiss(openMover(cx, serverID, ddEnabledState),
		                                 toCrustacean(serverID),
		                                 toCrustacean(tssPairID.orDefault(UID())),
		                                 toCrustacean(lock),
		                                 c);
	});
}

Future<Void> removeKeysFromFailedServer(Database const& cx,
                                        UID const& serverID,
                                        std::vector<UID> const& teamForDroppedRange,
                                        MoveKeysLock const& lock,
                                        const DDEnabledState* const& ddEnabledState) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion c) {
		return crustacean_server_forfeit(openMover(cx, serverID, ddEnabledState),
		                                 toCrustacean(serverID),
		                                 toCrustacean(teamForDroppedRange),
		                                 toCrustacean(lock),
		                                 c);
	});
}

void seedShardServers(Arena& arena, CommitTransactionRef& tr, std::vector<StorageServerInterface> servers) {
	StorageMetadataType metadata(StorageMetadataType::currentTime());
	std::vector<Founder> founders;
	founders.reserve(servers.size());
	for (const auto& server : servers) {
		founders.emplace_back(server, metadata);
	}
	std::vector<CrustaceanFounder> views;
	for (const auto& founder : founders) {
		views.push_back(founder.view());
	}
	tr.read_snapshot = 0;
	tr.read_conflict_ranges.push_back_deep(arena, allKeys);
	UID change = deterministicRandom()->randomUniqueID();
	UID shard = SERVER_KNOBS->SHARD_ENCODE_LOCATION_METADATA
	                ? newDataMoveId(
	                      deterministicRandom()->randomUInt64(), AssignEmptyRange::False, DataMoveType::LOGICAL)
	                : UID();
	Seeding seeding{ arena, tr };
	crustacean_founding_writes({ views.data(), views.size() },
	                           CLIENT_KNOBS->TAG_ENCODE_KEY_SERVERS,
	                           toCrustacean(change),
	                           toCrustacean(shard),
	                           &seeding,
	                           writeSeed);
}
