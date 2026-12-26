#include "CrustaceanCipher.h"
#include "CrustaceanMetadata.h"
#include <unordered_map>

struct CrustaceanCipherTraits {
	uint64_t salt;
	CrustaceanKey base;
	int64_t refreshAt, expireAt;
};

extern "C" {
CrustaceanVault* crustacean_vault_new();
void crustacean_vault_every(const CrustaceanVault*, int64_t domain, CrustaceanCollector<BlobCipherKey*>);

CrustaceanOutcome crustacean_cipher_forge(const CrustaceanCipherMaterial* material) {
	return attempted([&] {
		return new BlobCipherKey(material->seal.domain,
		                         material->seal.key,
		                         material->base.first,
		                         material->base.count,
		                         material->seal.check,
		                         material->refreshAt,
		                         material->expireAt);
	});
}
CrustaceanOutcome crustacean_cipher_forge_salted(const CrustaceanCipherMaterial* material) {
	return attempted([&] {
		return new BlobCipherKey(material->seal.domain,
		                         material->seal.key,
		                         material->base.first,
		                         material->base.count,
		                         material->seal.check,
		                         material->seal.salt,
		                         material->refreshAt,
		                         material->expireAt);
	});
}
void crustacean_cipher_retain(BlobCipherKey* cipher) {
	cipher->addref();
}
void crustacean_cipher_release(BlobCipherKey* cipher) {
	cipher->delref();
}
void crustacean_cipher_erase(BlobCipherKey* cipher) {
	cipher->reset();
}
CrustaceanCipherTraits crustacean_cipher_traits(BlobCipherKey* cipher) {
	return { cipher->getSalt(),
		     toCipherText(cipher->rawBaseCipher(), cipher->getBaseCipherLen()),
		     int64_t(cipher->getRefreshAtTS()),
		     int64_t(cipher->getExpireAtTS()) };
}
void crustacean_cipher_tally(int32_t tally) {
	BlobCipherMetrics* const metrics = BlobCipherMetrics::getInstance();
	Counter* const counters[] = { &metrics->cipherKeyCacheHit,       &metrics->cipherKeyCacheMiss,
		                          &metrics->cipherKeyCacheExpired,   &metrics->latestCipherKeyCacheHit,
		                          &metrics->latestCipherKeyCacheMiss, &metrics->latestCipherKeyCacheNeedsRefresh };
	++*counters[tally];
}
}

CrustaceanVault* crustaceanVault(const BlobCipherKeyCache* cache) {
	static auto* const vaults = new std::unordered_map<const BlobCipherKeyCache*, CrustaceanVault*>();
	CrustaceanVault*& vault = (*vaults)[cache];
	if (vault == nullptr) {
		vault = crustacean_vault_new();
	}
	return vault;
}
Reference<BlobCipherKey> takeCipher(int32_t code, BlobCipherKey* const& cipher) {
	demandCipher(code);
	return Reference<BlobCipherKey>(cipher);
}
std::vector<Reference<BlobCipherKey>> crustaceanCiphers(const BlobCipherKeyCache* cache, int64_t domain) {
	std::vector<Reference<BlobCipherKey>> ciphers;
	crustacean_vault_every(crustaceanVault(cache), domain, { &ciphers, [](void* ciphers, BlobCipherKey* cipher) {
		                                                        static_cast<std::vector<Reference<BlobCipherKey>>*>(ciphers)
		                                                            ->push_back(Reference<BlobCipherKey>(cipher));
	                                                        } });
	return ciphers;
}
CrustaceanSeal toCipherSeal(const BlobCipherDetails& details, uint32_t check) {
	return { details.encryptDomainId, details.baseCipherId, details.salt, check };
}
CrustaceanSeal toCipherSeal(const BlobCipherKey& key) {
	return toCipherSeal(key.details(), key.getBaseCipherKCV());
}
CrustaceanSealingKeys toSealingKeys(const Reference<BlobCipherKey>& text, const CrustaceanSealingKeyRef& header) {
	const bool given = header.present() && header.get().isValid();
	return { { toCipherSeal(*text), text->data() },
		     given ? CrustaceanSealingKey{ toCipherSeal(*header.get()), header.get()->data() }
		           : CrustaceanSealingKey{ {}, nullptr } };
}
CrustaceanSealVersions sealVersions() {
	return { CLIENT_KNOBS->ENCRYPT_HEADER_FLAGS_VERSION,
		     CLIENT_KNOBS->ENCRYPT_HEADER_AES_CTR_NO_AUTH_VERSION,
		     CLIENT_KNOBS->ENCRYPT_HEADER_AES_CTR_HMAC_SHA_AUTH_VERSION,
		     CLIENT_KNOBS->ENCRYPT_HEADER_AES_CTR_AES_CMAC_AUTH_VERSION };
}
CrustaceanSealFlags toSealFlags(const BlobCipherEncryptHeaderFlagsV1& flags) {
	return { flags.encryptMode, flags.authTokenMode, flags.authTokenAlgo };
}

namespace {

void describe(CrustaceanSealedHeader& sealed, const AesCtrNoAuth& header) {
	sealed.text = toCipherSeal(header.v1.cipherTextDetails, header.v1.textKCV);
	memcpy(sealed.vector, header.v1.iv, AES_256_IV_LENGTH);
}
template <class Params>
void describe(CrustaceanSealedHeader& sealed, const AesCtrWithAuth<Params>& header) {
	sealed.text = toCipherSeal(header.v1.cipherTextDetails, header.v1.textKCV);
	sealed.header = toCipherSeal(header.v1.cipherHeaderDetails, header.v1.headerKCV);
	memcpy(sealed.vector, header.v1.iv, AES_256_IV_LENGTH);
	memcpy(sealed.token, header.v1.authToken, Params::authTokenSize);
}

BlobCipherDetails toDetails(const CrustaceanSeal& seal) {
	return BlobCipherDetails(seal.domain, seal.key, seal.salt);
}
AesCtrNoAuth plainHeader(const CrustaceanSealedHeader& sealed) {
	AesCtrNoAuthV1 header(toDetails(sealed.text), sealed.text.check, sealed.vector, AES_256_IV_LENGTH);
	return AesCtrNoAuth(header);
}
template <class Params>
AesCtrWithAuth<Params> signedHeader(const CrustaceanSealedHeader& sealed) {
	AesCtrWithAuthV1<Params> header(toDetails(sealed.text),
	                                sealed.text.check,
	                                toDetails(sealed.header),
	                                sealed.header.check,
	                                sealed.vector,
	                                AES_256_IV_LENGTH);
	memcpy(header.authToken, sealed.token, Params::authTokenSize);
	return AesCtrWithAuth<Params>(header);
}

} // namespace

CrustaceanSealedHeader toSealedHeader(const BlobCipherEncryptHeaderRef& header) {
	CrustaceanSealedHeader sealed{};
	sealed.flags = toSealFlags(std::get<BlobCipherEncryptHeaderFlagsV1>(header.flags));
	sealed.layout = uint8_t(header.algoHeader.index());
	sealed.version = header.algoHeaderVersion();
	std::visit([&](const auto& layout) { describe(sealed, layout); }, header.algoHeader);
	return sealed;
}
void takeSealedHeader(BlobCipherEncryptHeaderRef* header, const CrustaceanSealedHeader& sealed) {
	switch (sealed.layout) {
	case 0:
		header->algoHeader = plainHeader(sealed);
		return;
	case 1:
		header->algoHeader = signedHeader<AesCtrWithHmacParams>(sealed);
		return;
	default:
		header->algoHeader = signedHeader<AesCtrWithCmacParams>(sealed);
	}
}
EVP_CIPHER_CTX* openCipherStream(const uint8_t* secret, const uint8_t* vector) {
	return reinterpret_cast<EVP_CIPHER_CTX*>(crustacean_stream_open(secret, vector));
}
