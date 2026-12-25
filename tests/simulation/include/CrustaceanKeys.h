#pragma once
#include "CrustaceanFlow.h"
#include "fdbclient/EncryptKeyProxyInterface.h"
#include "fdbserver/KmsConnectorInterface.h"
#include <variant>

template <class T>
struct CrustaceanCipherItems {
	const T* first;
	size_t count;

	const T* begin() const { return first; }
	const T* end() const { return first + count; }
};

template <class T>
CrustaceanCipherItems<T> toCipherItems(const std::vector<T>& items) {
	return { items.data(), items.size() };
}

struct CrustaceanCipherId {
	uint64_t parts[2];
	int32_t given;
};

inline CrustaceanCipherId toCipherId(const UID& id) {
	return { { id.first(), id.second() }, 1 };
}
inline CrustaceanCipherId toCipherId(const Optional<UID>& id) {
	return id.present() ? toCipherId(id.get()) : CrustaceanCipherId{ { 0, 0 }, 0 };
}
inline Optional<UID> toUID(const CrustaceanCipherId& id) {
	return id.given ? Optional<UID>(UID(id.parts[0], id.parts[1])) : Optional<UID>();
}

struct CrustaceanCipherWantedKey {
	int64_t domain;
	uint64_t key;
	int32_t domainGiven;
};

struct CrustaceanCipherDatedKey {
	int64_t domain;
	uint64_t key;
	CrustaceanKey secret;
	int64_t refreshAt, expireAt;
	uint32_t check;
};

struct CrustaceanCipherInterval {
	int64_t seconds;
	int32_t given;
};

struct CrustaceanCipherGrant {
	int64_t domain;
	uint64_t key;
	CrustaceanKey secret;
	CrustaceanCipherInterval refreshAfter, expireAfter;
	uint32_t check;
};

struct CrustaceanCipherMetadata {
	int64_t domain;
	CrustaceanKey base;
	CrustaceanCipherItems<CrustaceanKey> partitions;
	double refreshAt, expireAt;
	int32_t baseGiven;
};

struct CrustaceanCipherHealth {
	double updated;
	int32_t kms, proxy;
};

struct CrustaceanCipherInquiryView {
	uint32_t kind;
	CrustaceanCipherId trace;
	CrustaceanCipherItems<CrustaceanCipherWantedKey> wanted;
};

class CrustaceanCipherInquiry : NonCopyable {
public:
	using Request = std::variant<EKPGetBaseCipherKeysByIdsRequest,
	                             EKPGetLatestBaseCipherKeysRequest,
	                             EKPGetLatestBlobMetadataRequest,
	                             HaltEncryptKeyProxyRequest,
	                             EncryptKeyProxyHealthStatusRequest,
	                             KmsConnLookupEKsByKeyIdsReq,
	                             KmsConnLookupEKsByDomainIdsReq,
	                             KmsConnBlobMetadataReq>;

	explicit CrustaceanCipherInquiry(Request request);
	CrustaceanCipherInquiryView view() const { return { uint32_t(request.index()), trace, toCipherItems(wanted) }; }

	const Request request;

private:
	std::vector<CrustaceanCipherWantedKey> wanted;
	CrustaceanCipherId trace;
};

class CrustaceanCipherGrants : NonCopyable {
public:
	template <class Answer>
	explicit CrustaceanCipherGrants(const Answer& answer) : arena(answer.cipherKeyDetails.arena()) {
		for (const EncryptCipherKeyDetailsRef& details : answer.cipherKeyDetails) {
			add(details);
		}
	}

	CrustaceanCipherItems<CrustaceanCipherGrant> view() const { return toCipherItems(grants); }

private:
	void add(const EncryptCipherKeyDetailsRef&);

	const Arena arena;
	std::vector<CrustaceanCipherGrant> grants;
};

class CrustaceanCipherMetadataList : NonCopyable {
public:
	explicit CrustaceanCipherMetadataList(Standalone<VectorRef<BlobMetadataDetailsRef>>);

	CrustaceanCipherItems<CrustaceanCipherMetadata> view() const { return toCipherItems(items); }

private:
	const Standalone<VectorRef<BlobMetadataDetailsRef>> details;
	std::vector<std::vector<CrustaceanKey>> partitions;
	std::vector<CrustaceanCipherMetadata> items;
};

Standalone<VectorRef<EncryptCipherKeyDetailsRef>> toDetails(CrustaceanCipherItems<CrustaceanCipherGrant>);
Standalone<VectorRef<BlobMetadataDetailsRef>> toDetails(CrustaceanCipherItems<CrustaceanCipherMetadata>);

uint64_t encode(const KmsConnLookupEKsByKeyIdsRep&);
uint64_t encode(const KmsConnLookupEKsByDomainIdsRep&);
uint64_t encode(const KmsConnBlobMetadataRep&);
