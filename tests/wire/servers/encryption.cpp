#include "fdbclient/EncryptKeyProxyInterface.h"
#include "fdbserver/KmsConnectorInterface.h"

#include "../harness.h"
#include "areas.h"
#include "values.h"

namespace {

std::vector<EKPBaseCipherDetails> ciphers(int size) {
	return many(size, [](int index) {
		return EKPBaseCipherDetails(
		    100 + index, 110 + index, numbered("cipher", index), 120 + index, 130 + index, 140 + index);
	});
}

std::vector<EncryptCipherDomainId> domains(int size) {
	return many(size, [](int index) { return EncryptCipherDomainId(150 - 151 * index); });
}

Standalone<VectorRef<BlobMetadataDetailsRef>> blobs(int size) {
	Standalone<VectorRef<BlobMetadataDetailsRef>> details;
	for (int index = 0; index < size; ++index) {
		details.push_back(
		    details.arena(),
		    BlobMetadataDetailsRef(details.arena(),
		                           160 + index,
		                           index == 1 ? Optional<StringRef>() : Optional<StringRef>(numbered("base", index)),
		                           packed<StringRef>(details.arena(),
		                                             index,
		                                             [](int part) { return numbered("part", part); }),
		                           170.5 + index,
		                           180.5 + index));
	}
	return details;
}

Standalone<VectorRef<EncryptCipherKeyDetailsRef>> keys(int size) {
	Standalone<VectorRef<EncryptCipherKeyDetailsRef>> details;
	for (int index = 0; index < size; ++index) {
		details.push_back(details.arena(),
		                  EncryptCipherKeyDetailsRef(details.arena(),
		                                             190 + index,
		                                             200 + index,
		                                             numbered("key", index),
		                                             210 + index,
		                                             maybe(index, int64_t(220 + index)),
		                                             maybe(2 - index, int64_t(230 + index))));
	}
	return details;
}

}

void encryption() {
	EncryptKeyProxyInterface proxy = reload(sample::encryptKeyProxy(1));
	answer("proxy_endpoints",
	       std::vector<Endpoint>{ proxy.haltEncryptKeyProxy.getEndpoint(),
	                              proxy.getBaseCipherKeysByIds.getEndpoint(),
	                              proxy.getLatestBaseCipherKeys.getEndpoint(),
	                              proxy.getLatestBlobMetadata.getEndpoint(),
	                              proxy.getHealthStatus.getEndpoint() });
	visit("halt", awaiting(HaltEncryptKeyProxyRequest(uid(1)), 2));
	visit("get_health", awaiting(EncryptKeyProxyHealthStatusRequest(), 3));
	KMSHealthStatus health;
	health.canConnectToKms = true;
	health.canConnectToEKP = false;
	health.lastUpdatedTS = 4.5;
	answer("health", health);
	each("get_by_ids", [](int size) {
		EKPGetBaseCipherKeysByIdsRequest request;
		request.baseCipherInfos =
		    many(size, [](int index) { return EKPGetBaseCipherKeysRequestInfo(5 - 6 * index, 7 + index); });
		request.debugId = maybe(size, uid(8));
		return awaiting(request, 9);
	});
	each_answer("by_ids", [](int size) {
		EKPGetBaseCipherKeysByIdsReply reply;
		reply.baseCipherDetails = ciphers(size);
		reply.numHits = 10;
		reply.error = maybe(size, encrypt_keys_fetch_failed());
		return reply;
	});
	each("get_latest", [](int size) {
		EKPGetLatestBaseCipherKeysRequest request;
		request.encryptDomainIds = domains(size);
		request.debugId = maybe(size, uid(11));
		return awaiting(request, 12);
	});
	each_answer("latest", [](int size) {
		EKPGetLatestBaseCipherKeysReply reply(ciphers(size));
		reply.numHits = 13;
		reply.error = maybe(size, encrypt_key_not_found());
		return reply;
	});
	each("get_blob_metadata", [](int size) {
		EKPGetLatestBlobMetadataRequest request;
		request.domainIds = domains(size);
		request.debugId = maybe(size, uid(14));
		return awaiting(request, 15);
	});
	each_answer("blob_metadata", [](int size) { return EKPGetLatestBlobMetadataReply(blobs(size)); });

	KmsConnectorInterface connector;
	open(connector.waitFailure, 16);
	visit("connector", connector);
	connector = reload(connector);
	answer("connector_endpoints",
	       std::vector<Endpoint>{ connector.ekLookupByIds.getEndpoint(),
	                              connector.ekLookupByDomainIds.getEndpoint(),
	                              connector.blobMetadataReq.getEndpoint() });
	each("look_up_ids", [](int size) {
		KmsConnLookupEKsByKeyIdsReq request;
		request.encryptKeyInfos = many(size, [](int index) {
			KmsConnLookupKeyIdsReqInfo info;
			info.domainId = maybe(index, EncryptCipherDomainId(17 + index));
			info.baseCipherId = 18 + index;
			return info;
		});
		request.debugId = maybe(size, uid(19));
		return awaiting(request, 20);
	});
	each_answer("ids_looked_up", [](int size) {
		KmsConnLookupEKsByKeyIdsRep reply;
		reply.cipherKeyDetails = keys(size);
		return reply;
	});
	each("look_up_domains", [](int size) {
		KmsConnLookupEKsByDomainIdsReq request;
		request.encryptDomainIds = domains(size);
		request.debugId = maybe(size, uid(21));
		return awaiting(request, 22);
	});
	each_answer("domains_looked_up", [](int size) {
		KmsConnLookupEKsByDomainIdsRep reply;
		reply.cipherKeyDetails = keys(size);
		return reply;
	});
	each("look_up_blobs", [](int size) {
		KmsConnBlobMetadataReq request;
		request.domainIds = domains(size);
		request.debugId = maybe(size, uid(23));
		return awaiting(request, 24);
	});
	each_answer("blobs_looked_up", [](int size) {
		KmsConnBlobMetadataRep reply;
		reply.metadataDetails = blobs(size);
		return reply;
	});
}
