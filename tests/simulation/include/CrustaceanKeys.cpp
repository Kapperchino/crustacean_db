#include "CrustaceanKeys.h"
#include "fdbclient/BlobCipher.h"

namespace {

template <class... Cases>
struct Match : Cases... {
	using Cases::operator()...;
};
template <class... Cases>
Match(Cases...) -> Match<Cases...>;

CrustaceanCipherInterval toInterval(const Optional<int64_t>& seconds) {
	return { seconds.orDefault(0), seconds.present() };
}
Optional<int64_t> toSeconds(const CrustaceanCipherInterval& interval) {
	return interval.given ? Optional<int64_t>(interval.seconds) : Optional<int64_t>();
}

std::vector<CrustaceanCipherWantedKey> toWanted(const std::vector<EncryptCipherDomainId>& domains) {
	std::vector<CrustaceanCipherWantedKey> wanted;
	wanted.reserve(domains.size());
	for (EncryptCipherDomainId domain : domains) {
		wanted.push_back({ domain, 0, 1 });
	}
	return wanted;
}

template <class Reply>
Reply refused(const Error& error) {
	Reply reply;
	reply.error = error;
	return reply;
}

} // namespace

Standalone<VectorRef<EncryptCipherKeyDetailsRef>> toDetails(CrustaceanCipherItems<CrustaceanCipherGrant> grants) {
	Standalone<VectorRef<EncryptCipherKeyDetailsRef>> details;
	for (const CrustaceanCipherGrant& grant : grants) {
		details.emplace_back_deep(details.arena(),
		                          grant.domain,
		                          grant.key,
		                          toRef(grant.secret),
		                          grant.check,
		                          toSeconds(grant.refreshAfter),
		                          toSeconds(grant.expireAfter));
	}
	return details;
}
Standalone<VectorRef<BlobMetadataDetailsRef>> toDetails(CrustaceanCipherItems<CrustaceanCipherMetadata> items) {
	Standalone<VectorRef<BlobMetadataDetailsRef>> details;
	for (const CrustaceanCipherMetadata& item : items) {
		VectorRef<StringRef> partitions;
		for (const CrustaceanKey& partition : item.partitions) {
			partitions.push_back(details.arena(), toRef(partition));
		}
		details.emplace_back_deep(details.arena(),
		                          item.domain,
		                          item.baseGiven ? Optional<StringRef>(toRef(item.base)) : Optional<StringRef>(),
		                          partitions,
		                          item.refreshAt,
		                          item.expireAt);
	}
	return details;
}

CrustaceanCipherInquiry::CrustaceanCipherInquiry(Request received)
  : request(std::move(received)), trace(toCipherId(Optional<UID>())) {
	std::visit(Match{ [&](const EKPGetBaseCipherKeysByIdsRequest& request) {
		                  for (const auto& info : request.baseCipherInfos) {
			                  wanted.push_back({ info.domainId, info.baseCipherId, 1 });
		                  }
		                  trace = toCipherId(request.debugId);
	                  },
	                  [&](const EKPGetLatestBaseCipherKeysRequest& request) {
		                  wanted = toWanted(request.encryptDomainIds);
		                  trace = toCipherId(request.debugId);
	                  },
	                  [&](const EKPGetLatestBlobMetadataRequest& request) {
		                  wanted = toWanted(request.domainIds);
		                  trace = toCipherId(request.debugId);
	                  },
	                  [&](const HaltEncryptKeyProxyRequest& request) { trace = toCipherId(request.requesterID); },
	                  [&](const EncryptKeyProxyHealthStatusRequest&) {},
	                  [&](const KmsConnLookupEKsByKeyIdsReq& request) {
		                  for (const auto& info : request.encryptKeyInfos) {
			                  wanted.push_back(
			                      { info.domainId.orDefault(0), info.baseCipherId, info.domainId.present() });
		                  }
		                  trace = toCipherId(request.debugId);
	                  },
	                  [&](const KmsConnLookupEKsByDomainIdsReq& request) {
		                  wanted = toWanted(request.encryptDomainIds);
		                  trace = toCipherId(request.debugId);
	                  },
	                  [&](const KmsConnBlobMetadataReq& request) {
		                  wanted = toWanted(request.domainIds);
		                  trace = toCipherId(request.debugId);
	                  } },
	           request);
}

void CrustaceanCipherGrants::add(const EncryptCipherKeyDetailsRef& details) {
	grants.push_back({ details.encryptDomainId,
	                   details.encryptKeyId,
	                   toCrustacean(details.encryptKey),
	                   toInterval(details.refreshAfterSec),
	                   toInterval(details.expireAfterSec),
	                   details.encryptKCV });
}

CrustaceanCipherMetadataList::CrustaceanCipherMetadataList(Standalone<VectorRef<BlobMetadataDetailsRef>> list) : details(list) {
	partitions.reserve(details.size());
	items.reserve(details.size());
	for (const BlobMetadataDetailsRef& item : details) {
		auto& locations = partitions.emplace_back();
		for (const StringRef& partition : item.partitions) {
			locations.push_back(toCrustacean(partition));
		}
		items.push_back({ item.domainId,
		                  toCrustacean(item.base.orDefault(StringRef())),
		                  toCipherItems(locations),
		                  item.refreshAt,
		                  item.expireAt,
		                  item.base.present() });
	}
}

uint64_t encode(const KmsConnLookupEKsByKeyIdsRep& answer) {
	return reinterpret_cast<uint64_t>(new CrustaceanCipherGrants(answer));
}
uint64_t encode(const KmsConnLookupEKsByDomainIdsRep& answer) {
	return reinterpret_cast<uint64_t>(new CrustaceanCipherGrants(answer));
}
uint64_t encode(const KmsConnBlobMetadataRep& answer) {
	return reinterpret_cast<uint64_t>(new CrustaceanCipherMetadataList(answer.metadataDetails));
}

extern "C" {

CrustaceanCipherInquiryView crustacean_cipher_inquiry_view(const CrustaceanCipherInquiry* inquiry) {
	return inquiry->view();
}
void crustacean_cipher_inquiry_drop(const CrustaceanCipherInquiry* inquiry) {
	delete inquiry;
}

void crustacean_cipher_inquiry_answer_keys(const CrustaceanCipherInquiry* inquiry,
                                    CrustaceanCipherItems<CrustaceanCipherDatedKey> keys,
                                    size_t hits) {
	auto answer = [&](const auto& request, auto reply) {
		reply.baseCipherDetails.reserve(keys.count);
		for (const CrustaceanCipherDatedKey& key : keys) {
			reply.baseCipherDetails.emplace_back(
			    key.domain, key.key, Standalone<StringRef>(toRef(key.secret)), key.check, key.refreshAt, key.expireAt);
		}
		reply.numHits = hits;
		request.reply.send(reply);
	};
	std::visit(Match{ [&](const EKPGetBaseCipherKeysByIdsRequest& request) {
		                  answer(request, EKPGetBaseCipherKeysByIdsReply());
	                  },
	                  [&](const EKPGetLatestBaseCipherKeysRequest& request) {
		                  answer(request, EKPGetLatestBaseCipherKeysReply());
	                  },
	                  [](const auto&) { UNREACHABLE(); } },
	           inquiry->request);
}

void crustacean_cipher_inquiry_answer_grants(const CrustaceanCipherInquiry* inquiry, CrustaceanCipherItems<CrustaceanCipherGrant> grants) {
	auto answer = [&](const auto& request, auto reply) {
		reply.cipherKeyDetails = toDetails(grants);
		request.reply.send(reply);
	};
	std::visit(
	    Match{ [&](const KmsConnLookupEKsByKeyIdsReq& request) { answer(request, KmsConnLookupEKsByKeyIdsRep()); },
	           [&](const KmsConnLookupEKsByDomainIdsReq& request) {
		           answer(request, KmsConnLookupEKsByDomainIdsRep());
	           },
	           [](const auto&) { UNREACHABLE(); } },
	    inquiry->request);
}

void crustacean_cipher_inquiry_answer_metadata(const CrustaceanCipherInquiry* inquiry, CrustaceanCipherItems<CrustaceanCipherMetadata> items) {
	std::visit(Match{ [&](const EKPGetLatestBlobMetadataRequest& request) {
		                  request.reply.send(EKPGetLatestBlobMetadataReply(toDetails(items)));
	                  },
	                  [&](const KmsConnBlobMetadataReq& request) {
		                  KmsConnBlobMetadataRep reply;
		                  reply.metadataDetails = toDetails(items);
		                  request.reply.send(reply);
	                  },
	                  [](const auto&) { UNREACHABLE(); } },
	           inquiry->request);
}

void crustacean_cipher_inquiry_answer_health(const CrustaceanCipherInquiry* inquiry, CrustaceanCipherHealth health) {
	std::get<EncryptKeyProxyHealthStatusRequest>(inquiry->request)
	    .reply.send(KMSHealthStatus(health.kms, health.proxy, health.updated));
}

void crustacean_cipher_inquiry_acknowledge(const CrustaceanCipherInquiry* inquiry) {
	std::get<HaltEncryptKeyProxyRequest>(inquiry->request).reply.send(Void());
}

void crustacean_cipher_inquiry_refuse(const CrustaceanCipherInquiry* inquiry, CrustaceanOutcome outcome) {
	Error error = toError(outcome);
	std::visit(Match{ [&](const EKPGetBaseCipherKeysByIdsRequest& request) {
		                  request.reply.send(refused<EKPGetBaseCipherKeysByIdsReply>(error));
	                  },
	                  [&](const EKPGetLatestBaseCipherKeysRequest& request) {
		                  request.reply.send(refused<EKPGetLatestBaseCipherKeysReply>(error));
	                  },
	                  [&](const auto& request) { request.reply.sendError(error); } },
	           inquiry->request);
}

CrustaceanCipherItems<CrustaceanCipherGrant> crustacean_cipher_grants_view(const CrustaceanCipherGrants* grants) {
	return grants->view();
}
void crustacean_cipher_grants_drop(const CrustaceanCipherGrants* grants) {
	delete grants;
}
CrustaceanCipherItems<CrustaceanCipherMetadata> crustacean_cipher_metadata_view(const CrustaceanCipherMetadataList* items) {
	return items->view();
}
void crustacean_cipher_metadata_drop(const CrustaceanCipherMetadataList* items) {
	delete items;
}

CrustaceanOutcome crustacean_cipher_check_value(CrustaceanKey secret, uint32_t* check) {
	return attempted([&] { *check = Sha256KCV().computeKCV(secret.first, secret.count); });
}

CrustaceanCipherId crustacean_cipher_unique_id() {
	return toCipherId(deterministicRandom()->randomUniqueID());
}
}
