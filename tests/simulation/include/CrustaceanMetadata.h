#pragma once
#include "CrustaceanBytes.h"
#include "fdbclient/CommitTransaction.h"
#include "fdbserver/ApplyMetadataMutation.h"

static_assert(sizeof(Tag) == 3);
static_assert(sizeof(MutationRef) == 44);
static_assert(offsetof(MutationRef, param1) == 4);
static_assert(offsetof(MutationRef, param2) == 16);

struct CrustaceanStore;
struct CrustaceanContact;
struct CrustaceanOutbox;
struct CrustaceanPlacement;

struct CrustaceanProxyUid {
	uint64_t first, second;
};
struct CrustaceanUids {
	const CrustaceanProxyUid* first;
	size_t count;
};
struct CrustaceanProxyTag {
	uint8_t bytes[3];
};
struct CrustaceanProxyTags {
	const CrustaceanProxyTag* first;
	size_t count;
};
struct CrustaceanMutations {
	const MutationRef* first;
	size_t count;
};
struct CrustaceanIdentity {
	CrustaceanProxyUid id, original;
	int32_t hasOriginal;
};
struct CrustaceanTenant {
	int64_t id;
	CrustaceanKey name, stored;
	int32_t locked;
};
struct CrustaceanCheckpoint {
	CrustaceanUids servers;
	CrustaceanKey description;
};
struct CrustaceanAssignment {
	CrustaceanKey key, value;
};
enum class CrustaceanNoticeForm : int32_t { Silent, Privatized, ServerKeys, Checkpoint };
struct CrustaceanNotice {
	CrustaceanNoticeForm form;
	const char* event;
	CrustaceanProxyUid server;
	size_t position;
	CrustaceanKey checkpoint;
};
enum class CrustaceanOccurrenceForm : int32_t { ClientInfo, Registration, Restart, Overwrite };
struct CrustaceanOccurrence {
	CrustaceanOccurrenceForm form;
	int32_t sent, recovering;
	CrustaceanKey previous;
};
struct CrustaceanOccasion {
	int32_t recovering;
	int64_t retiringAt;
};
struct CrustaceanMetadataBatch {
	const CrustaceanStore* store;
	CrustaceanProxyUid id;
	CrustaceanMutations mutations;
	CrustaceanOccasion occasion;
	CrustaceanOutbox* outbox;
};
struct CrustaceanApplied {
	int32_t error, reconfigured;
};
template <class T>
struct CrustaceanCollector {
	void* collected;
	void (*collect)(void* collected, T item);
	void operator()(T item) const { collect(collected, item); }
};

extern "C" {
CrustaceanApplied crustacean_metadata_apply_on_master(CrustaceanMetadataBatch);
CrustaceanApplied crustacean_metadata_apply_on_resolver(CrustaceanMetadataBatch, CrustaceanPlacement*);
}

inline bool reconfigures(CrustaceanApplied applied) {
	crustaceanThrow(applied.error);
	return applied.reconfigured;
}

const StorageServerInterface& contactOf(const CrustaceanContact*);

inline UID toUid(CrustaceanProxyUid id) {
	return UID(id.first, id.second);
}
inline CrustaceanProxyUid toCrustacean(const UID& id) {
	return { id.first(), id.second() };
}
inline Tag toTag(CrustaceanProxyTag encoded) {
	Tag tag;
	memcpy(&tag, encoded.bytes, sizeof(tag));
	return tag;
}
inline CrustaceanProxyTag toCrustacean(const Tag& tag) {
	CrustaceanProxyTag encoded;
	memcpy(encoded.bytes, &tag, sizeof(tag));
	return encoded;
}
inline KeyRangeRef toRef(const CrustaceanSpan& span) {
	return KeyRangeRef(toRef(span.begin), toRef(span.end));
}

using CrustaceanCiphers = std::unordered_map<EncryptCipherDomainId, Reference<BlobCipherKey>>;

struct CrustaceanOutbox {
	const SpanContext& span;
	LogPushData& messages;
	const CrustaceanCiphers* ciphers;
	const EncryptionAtRestMode mode;
	const uint16_t checksumIndex;
	const UID& id;
	const VectorRef<MutationRef>& mutations;

	void address(CrustaceanProxyTags tags) const;
	MutationRef privatized(MutationRef::Type type, StringRef first, StringRef second) const;
	void notify(const CrustaceanNotice& notice, CrustaceanProxyTags tags, const MutationRef& mutation) const;
	void send(const CrustaceanNotice& notice, CrustaceanProxyTags tags, const MutationRef& mutation) const;
	void write(CrustaceanProxyTags tags, const MutationRef& mutation) const;
};

struct CrustaceanPlacement {
	KeyRangeMap<ServerCacheInfo>& shards;
	std::map<UID, Reference<StorageInfo>>* servers;
	IKeyValueStore* store;
};
