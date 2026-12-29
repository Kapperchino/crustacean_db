#pragma once
#include "fdbclient/BlobCipher.h"
#include "fdbclient/EncryptKeyProxyInterface.h"
#include "fdbclient/GetEncryptCipherKeys.h"
#include <unordered_map>
#include <unordered_set>

class CrustaceanKeyDesk : NonCopyable {
public:
	explicit CrustaceanKeyDesk(BlobCipherMetrics::UsageType usage) : usage(usage) {}
	virtual ~CrustaceanKeyDesk() {}
	virtual bool available() const = 0;
	virtual Optional<EncryptKeyProxyInterface> proxy() const = 0;
	virtual Future<Void> changed() const = 0;

	const BlobCipherMetrics::UsageType usage;
};

template <class T>
class CrustaceanKeyDeskOf final : public CrustaceanKeyDesk {
public:
	CrustaceanKeyDeskOf(const Reference<AsyncVar<T> const>& db, BlobCipherMetrics::UsageType usage)
	  : CrustaceanKeyDesk(usage), db(db) {}
	bool available() const override { return db.isValid(); }
	Optional<EncryptKeyProxyInterface> proxy() const override { return getEncryptKeyProxyInterface(db); }
	Future<Void> changed() const override { return db->onChange(); }

private:
	const Reference<AsyncVar<T> const> db;
};

using CrustaceanLatestKeys = std::unordered_map<EncryptCipherDomainId, Reference<BlobCipherKey>>;
using CrustaceanKnownKeys = std::unordered_map<BlobCipherDetails, Reference<BlobCipherKey>>;

Future<CrustaceanLatestKeys> crustaceanLatestKeys(CrustaceanKeyDesk* desk,
                                                  const std::unordered_set<EncryptCipherDomainId>& domains);
Future<CrustaceanKnownKeys> crustaceanKnownKeys(CrustaceanKeyDesk* desk,
                                                const std::unordered_set<BlobCipherDetails>& details);
Future<TextAndHeaderCipherKeys> crustaceanLatestPair(CrustaceanKeyDesk* desk, EncryptCipherDomainId domain);
Future<TextAndHeaderCipherKeys> crustaceanKnownPair(CrustaceanKeyDesk* desk,
                                                    const BlobCipherDetails& text,
                                                    const Optional<BlobCipherDetails>& header);
