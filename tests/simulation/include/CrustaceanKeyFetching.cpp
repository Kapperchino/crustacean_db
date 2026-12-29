#include "CrustaceanKeyFetching.h"
#include "CrustaceanCipher.h"
#include "CrustaceanFlow.h"
#include "CrustaceanBlobItems.h"
#include "fdbclient/Knobs.h"
#include "fdbclient/Tenant.h"

struct CrustaceanWantedCipher {
	int64_t domain;
	uint64_t key, salt;
};
struct CrustaceanBaseCipher {
	int64_t domain;
	uint64_t key;
	CrustaceanKey secret;
	int64_t refreshAt, expireAt;
	uint32_t check;
};
struct CrustaceanBaseCiphers : NonCopyable {
	template <class Reply>
	explicit CrustaceanBaseCiphers(const Reply& reply) : details(reply.baseCipherDetails), error(reply.error) {
		for (const EKPBaseCipherDetails& base : details) {
			view.push_back({ base.encryptDomainId,
			                 base.baseCipherId,
			                 toCrustacean(base.baseCipherKey),
			                 base.refreshAt,
			                 base.expireAt,
			                 base.baseCipherKCV });
		}
	}

	const std::vector<EKPBaseCipherDetails> details;
	const Optional<Error> error;
	std::vector<CrustaceanBaseCipher> view;
};

static uint64_t encode(const EKPGetLatestBaseCipherKeysReply& reply) {
	return reinterpret_cast<uint64_t>(new CrustaceanBaseCiphers(reply));
}
static uint64_t encode(const EKPGetBaseCipherKeysByIdsReply& reply) {
	return reinterpret_cast<uint64_t>(new CrustaceanBaseCiphers(reply));
}

extern "C" {
uint64_t crustacean_cipher_keys_latest(CrustaceanKeyDesk*, CrustaceanBlobItems<int64_t>, CrustaceanCompletion);
uint64_t crustacean_cipher_keys_known(CrustaceanKeyDesk*,
                                      CrustaceanBlobItems<CrustaceanWantedCipher>,
                                      CrustaceanCompletion);
}

static std::vector<Reference<BlobCipherKey>> toKeys(const Standalone<StringRef>& handles) {
	std::vector<Reference<BlobCipherKey>> keys;
	for (int place = 0; place < handles.size(); place += sizeof(BlobCipherKey*)) {
		BlobCipherKey* key;
		memcpy(&key, handles.begin() + place, sizeof(key));
		keys.emplace_back(key);
	}
	return keys;
}

static Future<std::vector<Reference<BlobCipherKey>>> latest(CrustaceanKeyDesk* desk,
                                                            const std::vector<int64_t>& domains) {
	return map(CrustaceanActor<Standalone<StringRef>>::run([&](CrustaceanCompletion completion) {
		           return crustacean_cipher_keys_latest(desk, toItems(domains), completion);
	           }),
	           [](const Standalone<StringRef>& handles) { return toKeys(handles); });
}

static Future<std::vector<Reference<BlobCipherKey>>> known(CrustaceanKeyDesk* desk,
                                                           const std::vector<BlobCipherDetails>& details) {
	std::vector<CrustaceanWantedCipher> wanted;
	for (const BlobCipherDetails& sought : details) {
		wanted.push_back({ sought.encryptDomainId, sought.baseCipherId, sought.salt });
	}
	return map(CrustaceanActor<Standalone<StringRef>>::run([&](CrustaceanCompletion completion) {
		           return crustacean_cipher_keys_known(desk, toItems(wanted), completion);
	           }),
	           [](const Standalone<StringRef>& handles) { return toKeys(handles); });
}

template <class Name>
static std::unordered_map<Name, Reference<BlobCipherKey>> named(const std::vector<Name>& names,
                                                                const std::vector<Reference<BlobCipherKey>>& keys) {
	std::unordered_map<Name, Reference<BlobCipherKey>> found;
	for (size_t place = 0; place < names.size(); place++) {
		found[names[place]] = keys[place];
	}
	return found;
}

Future<CrustaceanLatestKeys> crustaceanLatestKeys(CrustaceanKeyDesk* desk,
                                                  const std::unordered_set<EncryptCipherDomainId>& domains) {
	const std::vector<int64_t> names(domains.begin(), domains.end());
	return map(latest(desk, names),
	           [names](const std::vector<Reference<BlobCipherKey>>& keys) { return named(names, keys); });
}

Future<CrustaceanKnownKeys> crustaceanKnownKeys(CrustaceanKeyDesk* desk,
                                                const std::unordered_set<BlobCipherDetails>& details) {
	const std::vector<BlobCipherDetails> names(details.begin(), details.end());
	return map(known(desk, names),
	           [names](const std::vector<Reference<BlobCipherKey>>& keys) { return named(names, keys); });
}

Future<TextAndHeaderCipherKeys> crustaceanLatestPair(CrustaceanKeyDesk* desk, EncryptCipherDomainId domain) {
	return map(crustaceanLatestKeys(desk, { domain, ENCRYPT_HEADER_DOMAIN_ID }), [domain](const CrustaceanLatestKeys& keys) {
		return TextAndHeaderCipherKeys{ keys.at(domain), keys.at(ENCRYPT_HEADER_DOMAIN_ID) };
	});
}

Future<TextAndHeaderCipherKeys> crustaceanKnownPair(CrustaceanKeyDesk* desk,
                                                    const BlobCipherDetails& text,
                                                    const Optional<BlobCipherDetails>& header) {
	std::unordered_set<BlobCipherDetails> details{ text };
	if (header.present()) {
		details.insert(header.get());
	}
	return map(crustaceanKnownKeys(desk, details), [text, header](const CrustaceanKnownKeys& keys) {
		TextAndHeaderCipherKeys pair;
		(isEncryptHeaderDomain(text.encryptDomainId) ? pair.cipherHeaderKey : pair.cipherTextKey) = keys.at(text);
		if (header.present()) {
			const bool ofHeader = isEncryptHeaderDomain(header.get().encryptDomainId);
			(ofHeader ? pair.cipherHeaderKey : pair.cipherTextKey) = keys.at(header.get());
		}
		ASSERT(pair.cipherTextKey.isValid() && (!header.present() || pair.cipherHeaderKey.isValid()));
		return pair;
	});
}

static BlobCipherKey* kept(Reference<BlobCipherKey> key) {
	return key.extractPtr();
}

extern "C" {

void crustacean_key_desk_drop(CrustaceanKeyDesk* desk) {
	delete desk;
}
int32_t crustacean_key_desk_available(const CrustaceanKeyDesk* desk) {
	return desk->available();
}
int32_t crustacean_key_desk_proxy(const CrustaceanKeyDesk* desk, uint64_t* id) {
	const Optional<EncryptKeyProxyInterface> proxy = desk->proxy();
	if (proxy.present()) {
		id[0] = proxy.get().id().first();
		id[1] = proxy.get().id().second();
	}
	return proxy.present();
}
CrustaceanOperation* crustacean_key_desk_changed(const CrustaceanKeyDesk* desk) {
	return toOperation(desk->changed());
}
Standalone<StringRef>* crustacean_key_desk_usage(const CrustaceanKeyDesk* desk) {
	return new Standalone<StringRef>(StringRef(toString(desk->usage)));
}
BlobCipherKey* crustacean_key_desk_latest(int64_t domain) {
	return kept(BlobCipherKeyCache::getInstance()->getLatestCipherKey(domain));
}
BlobCipherKey* crustacean_key_desk_known(CrustaceanWantedCipher wanted) {
	return kept(BlobCipherKeyCache::getInstance()->getCipherKey(wanted.domain, wanted.key, wanted.salt));
}
CrustaceanOperation* crustacean_key_desk_ask_latest(const CrustaceanKeyDesk* desk,
                                                    CrustaceanBlobItems<int64_t> domains) {
	return toOperation(guarded([&]() -> Future<EKPGetLatestBaseCipherKeysReply> {
		EKPGetLatestBaseCipherKeysRequest request;
		request.encryptDomainIds.assign(domains.begin(), domains.end());
		return desk->proxy().get().getLatestBaseCipherKeys.getReply(request);
	}));
}
CrustaceanOperation* crustacean_key_desk_ask_known(const CrustaceanKeyDesk* desk,
                                                   CrustaceanBlobItems<CrustaceanWantedCipher> wanted) {
	return toOperation(guarded([&]() -> Future<EKPGetBaseCipherKeysByIdsReply> {
		EKPGetBaseCipherKeysByIdsRequest request;
		for (const CrustaceanWantedCipher& sought : wanted) {
			request.baseCipherInfos.emplace_back(sought.domain, sought.key);
		}
		return desk->proxy().get().getBaseCipherKeysByIds.getReply(request);
	}));
}
CrustaceanOutcome crustacean_base_ciphers_refusal(const CrustaceanBaseCiphers* ciphers) {
	return ciphers->error.present() ? failed(ciphers->error.get()) : CrustaceanOutcome{ 0, CrustaceanState::Ready, 0, 0 };
}
CrustaceanBlobItems<CrustaceanBaseCipher> crustacean_base_ciphers_view(const CrustaceanBaseCiphers* ciphers) {
	return toItems(ciphers->view);
}
void crustacean_base_ciphers_drop(CrustaceanBaseCiphers* ciphers) {
	delete ciphers;
}
CrustaceanOutcome crustacean_key_desk_keep_latest(const CrustaceanBaseCipher* base) {
	return attempted([&] {
		const StringRef secret = toRef(base->secret);
		return kept(BlobCipherKeyCache::getInstance()->insertCipherKey(
		    base->domain, base->key, secret.begin(), secret.size(), base->check, base->refreshAt, base->expireAt));
	});
}
CrustaceanOutcome crustacean_key_desk_keep_known(const CrustaceanBaseCipher* base, uint64_t salt) {
	return attempted([&] {
		const StringRef secret = toRef(base->secret);
		return kept(BlobCipherKeyCache::getInstance()->insertCipherKey(base->domain,
		                                                               base->key,
		                                                               secret.begin(),
		                                                               secret.size(),
		                                                               base->check,
		                                                               salt,
		                                                               base->refreshAt,
		                                                               base->expireAt));
	});
}
int32_t crustacean_key_desk_withholds(const CrustaceanKeyDesk* desk, int64_t domain) {
	if (!g_network || !g_network->isSimulated() || desk->usage != BlobCipherMetrics::RESTORE) {
		return false;
	}
	const auto withheld = parseStringToUnorderedSet<int64_t>(CLIENT_KNOBS->SIMULATION_EKP_TENANT_IDS_TO_DROP, ',');
	return !withheld.count(TenantInfo::INVALID_TENANT) && withheld.count(domain);
}
void crustacean_key_desk_measure(const CrustaceanKeyDesk* desk, uint32_t known, double seconds) {
	BlobCipherMetrics* const metrics = BlobCipherMetrics::getInstance();
	BlobCipherMetrics::CounterSet& counters = BlobCipherMetrics::counters(desk->usage);
	(known ? metrics->getCipherKeysLatency : metrics->getLatestCipherKeysLatency).addMeasurement(seconds);
	(known ? counters.getCipherKeysLatency : counters.getLatestCipherKeysLatency).addMeasurement(seconds);
}
BlobCipherKey* crustacean_cipher_key_share(BlobCipherKey* key) {
	key->addref();
	return key;
}
void crustacean_cipher_key_release(BlobCipherKey* key) {
	key->delref();
}
}
