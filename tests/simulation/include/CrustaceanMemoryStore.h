#pragma once
#include "CrustaceanDiskQueue.h"
#include "fdbclient/BlobCipher.h"
#include "fdbclient/GetEncryptCipherKeys.h"
#include "fdbclient/IKeyValueStore.h"
#include "fdbclient/Knobs.h"
#include "fdbserver/IKeyValueContainer.h"
#include "fdbserver/ServerDBInfo.actor.h"
#include "flow/genericactors.actor.h"

class CrustaceanVault : NonCopyable {
public:
	explicit CrustaceanVault(Reference<AsyncVar<ServerDBInfo> const> db) : db(db) {}

	Future<Void> refresh();
	Standalone<StringRef> seal(StringRef plain, size_t& headerBytes) const;
	Future<Standalone<StringRef>> open(StringRef header, StringRef contents) const;

private:
	Reference<AsyncVar<ServerDBInfo> const> db;
	TextAndHeaderCipherKeys keys;
};

struct CrustaceanStore;
struct CrustaceanStoreOptions {
	uint64_t id[2];
	int64_t memoryLimit, replacementBytes;
	double refreshInterval;
	IDiskQueue* log;
	const CrustaceanQueue* queue;
	CrustaceanVault* vault;
	int32_t disableSnapshot, replaceContent, exactRecovery, compressKeys;
};
struct CrustaceanVisitor {
	void* context;
	void (*visit)(void* context, CrustaceanKey key, CrustaceanKey value);
};
struct CrustaceanUsage {
	int64_t available, uncommitted;
};
extern "C" {
CrustaceanStore* crustacean_store_open(CrustaceanStoreOptions);
void crustacean_store_close(CrustaceanStore*);
int32_t crustacean_store_ready(const CrustaceanStore*);
uint64_t crustacean_store_recovered(const CrustaceanStore*, CrustaceanCompletion);
CrustaceanUsage crustacean_store_usage(const CrustaceanStore*);
void crustacean_store_set(const CrustaceanStore*, CrustaceanKey key, CrustaceanKey value);
void crustacean_store_clear(const CrustaceanStore*, CrustaceanSpan);
uint64_t crustacean_store_commit(const CrustaceanStore*, CrustaceanCompletion);
void crustacean_store_get(const CrustaceanStore*, CrustaceanKey key, CrustaceanVisitor);
int32_t crustacean_store_scan(const CrustaceanStore*,
                              CrustaceanSpan,
                              int32_t rows,
                              int32_t bytes,
                              CrustaceanVisitor);
void crustacean_store_resync(const CrustaceanStore*);
void crustacean_store_enable_snapshot(const CrustaceanStore*);
}

class CrustaceanMemoryStore final : public IKeyValueStore, NonCopyable {
public:
	CrustaceanMemoryStore(IDiskQueue* log,
	                      const CrustaceanQueue* queue,
	                      Reference<AsyncVar<ServerDBInfo> const> db,
	                      UID id,
	                      int64_t memoryLimit,
	                      KeyValueStoreType type,
	                      bool disableSnapshot,
	                      bool replaceContent,
	                      bool exactRecovery,
	                      bool enableEncryption)
	  : type(type), memoryLimit(memoryLimit), db(db), log(log),
	    vault(enableEncryption ? std::make_unique<CrustaceanVault>(db) : nullptr),
	    store(crustacean_store_open({ { id.first(), id.second() },
	                                  memoryLimit,
	                                  SERVER_KNOBS->REPLACE_CONTENTS_BYTES,
	                                  double(FLOW_KNOBS->ENCRYPT_KEY_REFRESH_INTERVAL),
	                                  log,
	                                  queue,
	                                  vault.get(),
	                                  disableSnapshot,
	                                  replaceContent,
	                                  exactRecovery,
	                                  SERVER_KNOBS->PREFIX_COMPRESS_KVS_MEM_SNAPSHOTS })) {
		static_assert(IKeyValueContainer::getElementBytes() == 72);
		static_assert(sizeof(KeyValueRef) == 24);
	}

	Future<Void> getError() const override { return log->getError(); }
	Future<Void> onClosed() const override { return log->onClosed(); }
	void dispose() override {
		crustacean_store_close(store);
		log->dispose();
		delete this;
	}
	void close() override {
		crustacean_store_close(store);
		log->close();
		delete this;
	}

	KeyValueStoreType getType() const override { return type; }
	StorageBytes getStorageBytes() const override {
		StorageBytes disk = log->getStorageBytes();
		CrustaceanUsage usage = crustacean_store_usage(store);
		auto usable = [&](int64_t memory, int64_t bytes) {
			return std::max<int64_t>(0, std::min(memory, bytes / 4 - usage.uncommitted));
		};
		return StorageBytes(usable(usage.available, disk.free),
		                    usable(memoryLimit, disk.total),
		                    disk.used,
		                    usable(usage.available, disk.available));
	}
	Future<EncryptionAtRestMode> encryptionMode() override {
		return EncryptionAtRestMode(EncryptionAtRestMode::DISABLED);
	}

	void set(KeyValueRef pair, const Arena*) override {
		crustacean_store_set(store, toCrustacean(pair.key), toCrustacean(pair.value));
	}
	void clear(KeyRangeRef range, const Arena*) override { crustacean_store_clear(store, toSpan(range)); }
	Future<Void> commit(bool) override {
		return CrustaceanActor<Void>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_store_commit(store, completion); });
	}
	const CrustaceanStore* handle() const { return store; }
	void resyncLog() override { crustacean_store_resync(store); }
	void enableSnapshot() override { crustacean_store_enable_snapshot(store); }

	Future<Optional<Value>> readValue(KeyRef key, Optional<ReadOptions> options) override {
		return readValuePrefix(key, std::numeric_limits<int>::max(), options);
	}
	Future<Optional<Value>> readValuePrefix(KeyRef key, int maxLength, Optional<ReadOptions>) override {
		if (crustacean_store_ready(store)) {
			return find(key, maxLength);
		}
		return map(recovered(), [this, key = Key(key), maxLength](const Void&) { return find(key, maxLength); });
	}
	Future<RangeResult> readRange(KeyRangeRef keys, int rowLimit, int byteLimit, Optional<ReadOptions>) override {
		if (crustacean_store_ready(store)) {
			return scan(keys, rowLimit, byteLimit);
		}
		return map(recovered(), [this, keys = KeyRange(keys), rowLimit, byteLimit](const Void&) {
			return scan(keys, rowLimit, byteLimit);
		});
	}

private:
	struct Found {
		int maxLength;
		Optional<Value> value;
	};

	static CrustaceanSpan toSpan(KeyRangeRef range) { return { toCrustacean(range.begin), toCrustacean(range.end) }; }

	Future<Void> recovered() const {
		return CrustaceanActor<Void>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_store_recovered(store, completion); });
	}

	Optional<Value> find(KeyRef key, int maxLength) const {
		Found found{ maxLength, {} };
		crustacean_store_get(store, toCrustacean(key), { &found, [](void* context, CrustaceanKey, CrustaceanKey value) {
			                                                auto found = static_cast<Found*>(context);
			                                                found->value = Value(toRef(value).substr(
			                                                    0, std::min<int>(found->maxLength, value.count)));
		                                                } });
		return found.value;
	}

	RangeResult scan(KeyRangeRef keys, int rowLimit, int byteLimit) const {
		RangeResult result;
		result.more = crustacean_store_scan(
		    store, toSpan(keys), rowLimit, byteLimit, { &result, [](void* context, CrustaceanKey key, CrustaceanKey value) {
			                                               auto result = static_cast<RangeResult*>(context);
			                                               result->push_back_deep(result->arena(),
			                                                                      KeyValueRef(toRef(key), toRef(value)));
		                                               } });
		return result;
	}

	const KeyValueStoreType type;
	const int64_t memoryLimit;
	const Reference<AsyncVar<ServerDBInfo> const> db;
	IDiskQueue* const log;
	const std::unique_ptr<CrustaceanVault> vault;
	CrustaceanStore* const store;
};
