#pragma once
#include "CrustaceanFlow.h"
#include "fdbclient/BlobCipher.h"
#include "fdbclient/Knobs.h"

struct CrustaceanVault;
struct CrustaceanStream;

struct CrustaceanSeal {
	int64_t domain;
	uint64_t key, salt;
	uint32_t check;
};
struct CrustaceanSealingKey {
	CrustaceanSeal seal;
	const uint8_t* secret;
};
struct CrustaceanSealingKeys {
	CrustaceanSealingKey text, header;
};
struct CrustaceanSealFlags {
	uint8_t cipher, mode, algorithm;
};
struct CrustaceanSealVersions {
	int32_t flags, plain, hmac, cmac;
};
struct CrustaceanSealedHeader {
	CrustaceanSealFlags flags;
	uint8_t layout;
	int32_t version;
	CrustaceanSeal text, header;
	uint8_t vector[AES_256_IV_LENGTH];
	uint8_t token[AUTH_TOKEN_MAX_SIZE];
};
struct CrustaceanCipherMaterial {
	CrustaceanSeal seal;
	CrustaceanKey base;
	int64_t refreshAt, expireAt;
};
struct CrustaceanCipherParts {
	const CrustaceanKey* first;
	size_t count;
};

extern "C" {
size_t crustacean_vault_size(const CrustaceanVault*);
void crustacean_vault_clear(CrustaceanVault*);
int32_t crustacean_vault_insert(CrustaceanVault*, const CrustaceanCipherMaterial*, BlobCipherKey**);
int32_t crustacean_vault_insert_salted(CrustaceanVault*, const CrustaceanCipherMaterial*, BlobCipherKey**);
int32_t crustacean_vault_latest(CrustaceanVault*, int64_t domain, BlobCipherKey**);
int32_t crustacean_vault_known(CrustaceanVault*, int64_t domain, uint64_t key, uint64_t salt, BlobCipherKey**);
int32_t crustacean_vault_reset(CrustaceanVault*, int64_t domain);
int32_t crustacean_cipher_derive(CrustaceanSeal, CrustaceanKey base, uint8_t* secret);
uint32_t crustacean_cipher_check(CrustaceanKey base);
int32_t crustacean_cipher_confirm_check(CrustaceanSeal, uint32_t persisted);
int32_t crustacean_cipher_confirm_details(CrustaceanSeal expected, CrustaceanSeal used);
int32_t crustacean_cipher_token(uint8_t algorithm, const uint8_t* secret, CrustaceanCipherParts, uint8_t* token);
CrustaceanStream* crustacean_stream_open(const uint8_t* secret, const uint8_t* vector);
void crustacean_stream_close(CrustaceanStream*);
int32_t crustacean_stream_copy(CrustaceanStream*, CrustaceanKey source, uint8_t* target);
int32_t crustacean_stream_finish(CrustaceanStream*, uint8_t* text, size_t length);
int32_t crustacean_header_admit_flags(const CrustaceanSealVersions*, int32_t version);
int32_t crustacean_header_admit_layout(const CrustaceanSealVersions*, CrustaceanSealFlags, int32_t version);
int32_t crustacean_header_size(int32_t flagsVersion, int32_t version, CrustaceanSealFlags, size_t* size);
int32_t crustacean_header_seal(CrustaceanSealedHeader*, const CrustaceanSealingKeys*, CrustaceanKey ciphertext);
int32_t crustacean_header_admit(const CrustaceanSealedHeader*,
                                const CrustaceanSealVersions*,
                                const CrustaceanSealingKeys*,
                                CrustaceanKey ciphertext);
int32_t crustacean_header_compare(const CrustaceanSealedHeader*,
                                  const CrustaceanSealVersions*,
                                  CrustaceanSeal text,
                                  CrustaceanSeal header,
                                  int32_t checkGiven,
                                  CrustaceanKey vector);
int32_t crustacean_envelope_seal(CrustaceanSealFlags,
                                 const uint8_t* vector,
                                 const CrustaceanSealingKeys*,
                                 CrustaceanKey ciphertext,
                                 uint8_t* envelope);
int32_t crustacean_envelope_inspect(const uint8_t* envelope, const CrustaceanSealingKeys*);
int32_t crustacean_envelope_authenticate(const uint8_t* envelope,
                                         const CrustaceanSealingKeys*,
                                         CrustaceanKey ciphertext);
}

using CrustaceanSealingKeyRef = Optional<Reference<BlobCipherKey>>;

inline void demandCipher(int32_t code) {
	if (code != error_code_success) {
		throw Error(code);
	}
}
inline CrustaceanKey toCipherText(const uint8_t* text, int length) {
	return toCrustacean(StringRef(text, length));
}
inline CrustaceanStream* toCipherStream(EVP_CIPHER_CTX* context) {
	return reinterpret_cast<CrustaceanStream*>(context);
}

CrustaceanVault* crustaceanVault(const BlobCipherKeyCache* cache);
Reference<BlobCipherKey> takeCipher(int32_t code, BlobCipherKey* const& cipher);
std::vector<Reference<BlobCipherKey>> crustaceanCiphers(const BlobCipherKeyCache* cache, int64_t domain);
CrustaceanSeal toCipherSeal(const BlobCipherDetails& details, uint32_t check);
CrustaceanSeal toCipherSeal(const BlobCipherKey& key);
CrustaceanSealingKeys toSealingKeys(const Reference<BlobCipherKey>& text, const CrustaceanSealingKeyRef& header);
CrustaceanSealVersions sealVersions();
CrustaceanSealFlags toSealFlags(const BlobCipherEncryptHeaderFlagsV1& flags);
CrustaceanSealedHeader toSealedHeader(const BlobCipherEncryptHeaderRef& header);
void takeSealedHeader(BlobCipherEncryptHeaderRef* header, const CrustaceanSealedHeader& sealed);
EVP_CIPHER_CTX* openCipherStream(const uint8_t* secret, const uint8_t* vector);
