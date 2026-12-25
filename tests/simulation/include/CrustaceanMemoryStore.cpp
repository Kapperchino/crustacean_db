#include "CrustaceanMemoryStore.h"
#include "flow/actorcompiler.h"

Future<Void> CrustaceanVault::refresh() {
	return map(
	    GetEncryptCipherKeys<ServerDBInfo>::getLatestSystemEncryptCipherKeys(db, BlobCipherMetrics::KV_MEMORY),
	    [this](const TextAndHeaderCipherKeys& latest) {
		    keys = latest;
		    return Void();
	    });
}

Standalone<StringRef> CrustaceanVault::seal(StringRef plain, size_t& headerBytes) const {
	ASSERT(keys.cipherTextKey.isValid() && keys.cipherHeaderKey.isValid());
	EncryptBlobCipherAes265Ctr cipher(
	    keys.cipherTextKey,
	    keys.cipherHeaderKey,
	    getEncryptAuthTokenMode(EncryptAuthTokenMode::ENCRYPT_HEADER_AUTH_TOKEN_MODE_SINGLE),
	    BlobCipherMetrics::KV_MEMORY);
	Arena arena;
	Standalone<StringRef> header;
	StringRef contents;
	if (CLIENT_KNOBS->ENABLE_CONFIGURABLE_ENCRYPTION) {
		BlobCipherEncryptHeaderRef cipherHeader;
		contents = cipher.encrypt(plain.begin(), plain.size(), &cipherHeader, arena);
		header = BlobCipherEncryptHeaderRef::toStringRef(cipherHeader);
	} else {
		BlobCipherEncryptHeader cipherHeader;
		contents = cipher.encrypt(plain.begin(), plain.size(), &cipherHeader, arena)->toStringRef();
		header = StringRef(reinterpret_cast<const uint8_t*>(&cipherHeader), BlobCipherEncryptHeader::headerSize);
	}
	ASSERT(header.size() > 0);
	headerBytes = header.size();
	return header.withSuffix(contents);
}

Future<Standalone<StringRef>> CrustaceanVault::open(StringRef header, StringRef contents) const {
	Standalone<StringRef> sealed(contents);
	if (CLIENT_KNOBS->ENABLE_CONFIGURABLE_ENCRYPTION) {
		Standalone<StringRef> headerBytes(header);
		auto cipherHeader = BlobCipherEncryptHeaderRef::fromStringRef(headerBytes);
		return map(GetEncryptCipherKeys<ServerDBInfo>::getEncryptCipherKeys(db, cipherHeader, BlobCipherMetrics::KV_MEMORY),
		           [cipherHeader, sealed](const TextAndHeaderCipherKeys& keys) {
			           Arena arena;
			           DecryptBlobCipherAes256Ctr cipher(
			               keys.cipherTextKey, keys.cipherHeaderKey, cipherHeader.getIV(), BlobCipherMetrics::KV_MEMORY);
			           StringRef plain = cipher.decrypt(sealed.begin(), sealed.size(), cipherHeader, arena);
			           return Standalone<StringRef>(plain, arena);
		           });
	}
	BlobCipherEncryptHeader cipherHeader = *reinterpret_cast<const BlobCipherEncryptHeader*>(header.begin());
	return map(GetEncryptCipherKeys<ServerDBInfo>::getEncryptCipherKeys(db, cipherHeader, BlobCipherMetrics::KV_MEMORY),
	           [cipherHeader, sealed](const TextAndHeaderCipherKeys& keys) {
		           Arena arena;
		           DecryptBlobCipherAes256Ctr cipher(
		               keys.cipherTextKey, keys.cipherHeaderKey, cipherHeader.iv, BlobCipherMetrics::KV_MEMORY);
		           StringRef plain = cipher.decrypt(sealed.begin(), sealed.size(), cipherHeader, arena)->toStringRef();
		           return Standalone<StringRef>(plain, arena);
	           });
}

extern "C" {

CrustaceanOperation* crustacean_log_read_next(IDiskQueue* log, int32_t bytes) {
	return toOperation(log->readNext(bytes));
}
int64_t crustacean_log_next_read(const IDiskQueue* log) {
	return log->getNextReadLocation().lo;
}
int64_t crustacean_log_push(IDiskQueue* log, CrustaceanKey contents) {
	return log->push(toRef(contents)).lo;
}
void crustacean_log_pop(IDiskQueue* log, int64_t to) {
	log->pop(to);
}
CrustaceanOperation* crustacean_log_commit(IDiskQueue* log) {
	return toOperation(log->commit());
}
int32_t crustacean_log_commit_overhead(const IDiskQueue* log) {
	return log->getCommitOverhead();
}

CrustaceanOperation* crustacean_vault_refresh(CrustaceanVault* vault) {
	return toOperation(vault->refresh());
}
Standalone<StringRef>* crustacean_vault_seal(const CrustaceanVault* vault, CrustaceanKey plain, size_t* headerBytes) {
	return new Standalone<StringRef>(vault->seal(toRef(plain), *headerBytes));
}
CrustaceanOperation* crustacean_vault_open(const CrustaceanVault* vault, CrustaceanKey header, CrustaceanKey contents) {
	try {
		return toOperation(vault->open(toRef(header), toRef(contents)));
	} catch (Error& damage) {
		return toOperation(Future<Standalone<StringRef>>(damage));
	}
}
}
