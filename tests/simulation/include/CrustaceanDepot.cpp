#include "CrustaceanDepot.h"
#include "CrustaceanKeys.h"
#include "fdbclient/BackupContainer.h"
#include "fdbclient/EncryptKeyProxyInterface.h"
#include "fdbclient/GetEncryptCipherKeys.h"
#include "fdbrpc/genericactors.actor.h"
#include "flow/genericactors.actor.h"

using CrustaceanKeysByDomain = std::unordered_map<EncryptCipherDomainId, Reference<BlobCipherKey>>;
using CrustaceanKeysByDetails = std::unordered_map<BlobCipherDetails, Reference<BlobCipherKey>>;

static uint64_t encode(const Reference<CrustaceanBlobKey>& key) {
	return reinterpret_cast<uint64_t>(Reference<CrustaceanBlobKey>(key).extractPtr());
}
static uint64_t encode(const Reference<IBackupFile>& file) {
	return reinterpret_cast<uint64_t>(new Reference<IBackupFile>(file));
}
static uint64_t encode(const EKPGetLatestBlobMetadataReply& answer) {
	return reinterpret_cast<uint64_t>(new CrustaceanCipherMetadataList(answer.blobMetadataDetails));
}

static BlobGranuleCipherKey toGranuleKey(Arena& arena, const CrustaceanBlobSeal& seal) {
	BlobGranuleCipherKey key;
	key.encryptDomainId = seal.seal.domain;
	key.baseCipherId = seal.seal.key;
	key.baseCipherKCV = seal.seal.check;
	key.salt = seal.seal.salt;
	key.baseCipher = StringRef(arena, toRef(seal.base));
	return key;
}

CrustaceanBlobKeys::CrustaceanBlobKeys(const CrustaceanBlobSeals& seals) {
	context.textCipherKey = toGranuleKey(arena, seals.text);
	context.headerCipherKey = toGranuleKey(arena, seals.header);
	context.ivRef = StringRef(arena, toRef(seals.vector));
}

CrustaceanBlobKey::CrustaceanBlobKey(const Reference<BlobCipherKey>& cipher)
  : key(BlobGranuleCipherKey::fromBlobCipherKey(cipher, arena)) {}

CrustaceanOperation* crustaceanLatestKey(const Reference<AsyncVar<ServerDBInfo> const>& db, int64_t domain) {
	std::unordered_set<EncryptCipherDomainId> domains{ domain };
	return toOperation(map(
	    GetEncryptCipherKeys<ServerDBInfo>::getLatestEncryptCipherKeys(db, domains, BlobCipherMetrics::BLOB_GRANULE),
	    [domain](const CrustaceanKeysByDomain& keys) {
		    auto found = keys.find(domain);
		    ASSERT(found != keys.end());
		    return makeReference<CrustaceanBlobKey>(found->second);
	    }));
}

CrustaceanOperation* crustaceanLatestHeaderKey(const Reference<AsyncVar<ServerDBInfo> const>& db) {
	return toOperation(map(
	    GetEncryptCipherKeys<ServerDBInfo>::getLatestSystemEncryptCipherKeys(db, BlobCipherMetrics::BLOB_GRANULE),
	    [](const TextAndHeaderCipherKeys& keys) {
		    ASSERT(keys.cipherHeaderKey.isValid());
		    return makeReference<CrustaceanBlobKey>(keys.cipherHeaderKey);
	    }));
}

CrustaceanOperation* crustaceanKnownKey(const Reference<AsyncVar<ServerDBInfo> const>& db, CrustaceanSeal sought) {
	BlobCipherDetails details(sought.domain, sought.key, sought.salt);
	std::unordered_set<BlobCipherDetails> wanted{ details };
	return toOperation(
	    map(GetEncryptCipherKeys<ServerDBInfo>::getEncryptCipherKeys(db, wanted, BlobCipherMetrics::BLOB_GRANULE),
	        [details](const CrustaceanKeysByDetails& keys) {
		        ASSERT(keys.size() == 1);
		        auto found = keys.find(details);
		        if (found == keys.end()) {
			        TraceEvent(SevError, "CipherKeyLookup_Failure")
			            .detail("EncryptDomainId", details.encryptDomainId)
			            .detail("BaseCipherId", details.baseCipherId)
			            .detail("Salt", details.salt);
			        throw encrypt_keys_fetch_failed();
		        }
		        return makeReference<CrustaceanBlobKey>(found->second);
	        }));
}

CrustaceanOperation* crustaceanTenantLocations(const Reference<AsyncVar<ServerDBInfo> const>& db,
                                               const int64_t* domains,
                                               size_t count) {
	return toOperation(guarded([&]() -> Future<EKPGetLatestBlobMetadataReply> {
		if (!db.isValid() || !db->get().client.encryptKeyProxy.present()) {
			return Never();
		}
		EKPGetLatestBlobMetadataRequest request;
		request.domainIds.assign(domains, domains + count);
		return brokenPromiseToNever(
		    db->get().client.encryptKeyProxy.get().getLatestBlobMetadata.getReply(request));
	}));
}

extern "C" {

CrustaceanOutcome crustacean_depot_open(CrustaceanKey url, int32_t backupLayout) {
	return attempted([&] {
		return new CrustaceanDepotStore(
		    BackupContainerFileSystem::openContainerFS(toRef(url).toString(), {}, {}, backupLayout != 0));
	});
}
CrustaceanDepotStore* crustacean_depot_clone(const CrustaceanDepotStore* store) {
	return new CrustaceanDepotStore(*store);
}
void crustacean_depot_drop(CrustaceanDepotStore* store) {
	delete store;
}
CrustaceanOperation* crustacean_depot_write_whole(const CrustaceanDepotStore* store,
                                                  CrustaceanKey name,
                                                  CrustaceanKey contents) {
	return toOperation(
	    guarded([&] { return (*store)->writeEntireFile(toRef(name).toString(), toRef(contents).toString()); }));
}
CrustaceanOperation* crustacean_depot_create(const CrustaceanDepotStore* store, CrustaceanKey name) {
	return toOperation(guarded([&] { return (*store)->writeFile(toRef(name).toString()); }));
}
CrustaceanOperation* crustacean_depot_read(const CrustaceanDepotStore* store, CrustaceanKey name) {
	return crustaceanOpened(guarded([&] { return (*store)->readFile(toRef(name).toString()); }));
}
CrustaceanOutcome crustacean_depot_delete(const CrustaceanDepotStore* store, CrustaceanKey name) {
	return attempted([&] { return toOperation((*store)->deleteFile(toRef(name).toString())); });
}

CrustaceanBlobKeys* crustacean_blob_keys_new(const CrustaceanBlobSeals* seals) {
	return new CrustaceanBlobKeys(*seals);
}
const BlobGranuleCipherKeysCtx* crustacean_blob_keys_context(const CrustaceanBlobKeys* keys) {
	return &keys->context;
}
void crustacean_blob_keys_drop(CrustaceanBlobKeys* keys) {
	delete keys;
}
CrustaceanBlobSeal crustacean_blob_key_view(const CrustaceanBlobKey* key) {
	return { { key->key.encryptDomainId, key->key.baseCipherId, key->key.salt, key->key.baseCipherKCV },
		     toCrustacean(key->key.baseCipher) };
}
void crustacean_blob_key_drop(CrustaceanBlobKey* key) {
	key->delref();
}
int32_t crustacean_random_filter() {
	return int32_t(CompressionUtils::getRandomFilter());
}
void crustacean_random_bytes(uint8_t* target, int32_t length) {
	deterministicRandom()->randomBytes(target, length);
}
}
