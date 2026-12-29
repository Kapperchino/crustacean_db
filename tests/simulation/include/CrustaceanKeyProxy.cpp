#include "CrustaceanKeyProxy.h"
#include "CrustaceanKeys.h"
#include "CrustaceanMailroom.h"
#include "fdbclient/Knobs.h"
#include "fdbrpc/Stats.h"
#include "fdbserver/KmsConnector.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/RESTKmsConnector.h"
#include "fdbserver/SimKmsConnector.h"
#include "fdbserver/WorkerInterface.actor.h"
#include "flow/ActorCollection.h"
#include "flow/actorcompiler.h"

namespace {

std::unique_ptr<KmsConnector> connector() {
	const std::string perf = "FDBPerfKmsConnector", rest = "RESTKmsConnector", simulated = "SimKmsConnector";
	if (g_network->isSimulated()) {
		return std::make_unique<SimKmsConnector>(simulated);
	}
	if (SERVER_KNOBS->KMS_CONNECTOR_TYPE == perf) {
		return std::make_unique<SimKmsConnector>(perf);
	}
	if (SERVER_KNOBS->KMS_CONNECTOR_TYPE == rest) {
		return std::make_unique<RESTKmsConnector>(rest);
	}
	throw not_implemented();
}

LatencySample sample(const char* name, UID id) {
	return LatencySample(name, id, SERVER_KNOBS->LATENCY_METRICS_LOGGING_INTERVAL, SERVER_KNOBS->LATENCY_SKETCH_ACCURACY);
}

} // namespace

struct CrustaceanKeyPort : NonCopyable {
	explicit CrustaceanKeyPort(const EncryptKeyProxyInterface& clients)
	  : clients(clients), metrics("EKPMetrics", clients.id().toString()),
	    tallies{ { "EKPCipherIdCacheMisses", metrics },
		         { "EKPCipherIdCacheHits", metrics },
		         { "EKPCipherDomainIdCacheMisses", metrics },
		         { "EKPCipherDomainIdCacheHits", metrics },
		         { "EKPCipherKeysRefreshed", metrics },
		         { "EKPNumResponseWithErrors", metrics },
		         { "EKPNumEncryptionKeyRefreshErrors", metrics },
		         { "EKPBlobMetadataCacheHits", metrics },
		         { "EKPBlobMetadataCacheMisses", metrics },
		         { "EKPBlobMetadataRefreshed", metrics },
		         { "EKPBlobMetadataRefreshErrors", metrics },
		         { "KMSHealthCheckErrors", metrics },
		         { "KMSHealthCheckRequests", metrics } },
	    latencies{ sample("EKPKmsLookupByIdsReqLatency", clients.id()),
		           sample("EKPKmsLookupByDomainIdsReqLatency", clients.id()),
		           sample("EKPKmsBlobMetadataReqLatency", clients.id()) },
	    logger(metrics.traceCounters("EncryptKeyProxyMetrics",
	                                 clients.id(),
	                                 SERVER_KNOBS->ENCRYPTION_LOGGING_INTERVAL,
	                                 "EncryptKeyProxyMetrics")),
	    companions(actorCollection(joining.getFuture())) {
		joining.send(traceRole(Role::ENCRYPT_KEY_PROXY, clients.id()));
		kms.initEndpoints();
		TraceEvent("EKPStart", clients.id()).detail("KmsConnectorInf", kms.id());
		kmsConnector = connector();
		TraceEvent("EKPActiveKmsConnector", clients.id())
		    .detail("ConnectorType", kmsConnector->getConnectorStr())
		    .detail("InfId", kms.id());
		joining.send(kmsConnector->connectorCore(kms));
	}

	const EncryptKeyProxyInterface clients;
	std::unique_ptr<KmsConnector> kmsConnector;
	CounterCollection metrics;
	Counter tallies[13];
	LatencySample latencies[3];
	Future<Void> logger;
	PromiseStream<Future<Void>> joining;
	Future<Void> companions;
	KmsConnectorInterface kms;
};

struct CrustaceanKeyProxySettings {
	CrustaceanCipherId id, kms;
	int64_t keyLifetime, keyRefreshInterval, healthInterval;
	double healthTimeout;
	int64_t metadataLifetime, metadataRefreshInterval;
	int32_t encrypted, metadataServed, longestEvent;
};

extern "C" {

uint64_t crustacean_key_proxy_serve(CrustaceanKeyPort*, CrustaceanKeyProxySettings, CrustaceanCompletion);

void crustacean_key_port_drop(CrustaceanKeyPort* port) {
	delete port;
}
CrustaceanOperation* crustacean_key_port_next(const CrustaceanKeyPort* port) {
	return nextLetter<CrustaceanCipherInquiry>(port->clients.getBaseCipherKeysByIds,
	                                     port->clients.getLatestBaseCipherKeys,
	                                     port->clients.getLatestBlobMetadata,
	                                     port->clients.haltEncryptKeyProxy,
	                                     port->clients.getHealthStatus);
}
CrustaceanOperation* crustacean_key_port_companions(CrustaceanKeyPort* port) {
	return toOperation(std::exchange(port->companions, Future<Void>()));
}
CrustaceanOperation* crustacean_key_port_known_keys(const CrustaceanKeyPort* port,
                                                    CrustaceanCipherItems<CrustaceanCipherWantedKey> wanted,
                                                    CrustaceanCipherId trace) {
	KmsConnLookupEKsByKeyIdsReq request;
	for (const CrustaceanCipherWantedKey& key : wanted) {
		request.encryptKeyInfos.emplace_back(key.domain, key.key);
	}
	request.debugId = toUID(trace);
	return awaited(guarded([&] { return port->kms.ekLookupByIds.getReply(request); }));
}
CrustaceanOperation* crustacean_key_port_latest_keys(const CrustaceanKeyPort* port,
                                                     CrustaceanCipherItems<int64_t> domains,
                                                     CrustaceanCipherId trace) {
	KmsConnLookupEKsByDomainIdsReq request;
	request.encryptDomainIds.assign(domains.begin(), domains.end());
	request.debugId = toUID(trace);
	return awaited(guarded([&] { return port->kms.ekLookupByDomainIds.getReply(request); }));
}
CrustaceanOperation* crustacean_key_port_metadata(const CrustaceanKeyPort* port,
                                                  CrustaceanCipherItems<int64_t> domains,
                                                  CrustaceanCipherId trace) {
	KmsConnBlobMetadataReq request;
	request.domainIds.assign(domains.begin(), domains.end());
	request.debugId = toUID(trace);
	return awaited(holdWhile(request, guarded([&] { return port->kms.blobMetadataReq.getReply(request); })));
}
void crustacean_key_port_count(CrustaceanKeyPort* port, uint32_t tally, int64_t amount) {
	port->tallies[tally] += amount;
}
void crustacean_key_port_time(CrustaceanKeyPort* port, uint32_t lookup, double seconds) {
	port->latencies[lookup].addMeasurement(seconds);
}
}

Future<Void> crustaceanKeyProxy(const EncryptKeyProxyInterface& clients, EncryptionAtRestMode mode) try {
	auto port = new CrustaceanKeyPort(clients);
	CrustaceanKeyProxySettings settings{ toCipherId(clients.id()),
		                                 toCipherId(port->kms.id()),
		                                 FLOW_KNOBS->ENCRYPT_CIPHER_KEY_CACHE_TTL,
		                                 FLOW_KNOBS->ENCRYPT_KEY_REFRESH_INTERVAL,
		                                 FLOW_KNOBS->ENCRYPT_KEY_HEALTH_CHECK_INTERVAL,
		                                 FLOW_KNOBS->EKP_HEALTH_CHECK_REQUEST_TIMEOUT,
		                                 SERVER_KNOBS->BLOB_METADATA_CACHE_TTL,
		                                 CLIENT_KNOBS->BLOB_METADATA_REFRESH_INTERVAL,
		                                 mode.isEncryptionEnabled(),
		                                 SERVER_KNOBS->ENABLE_REST_KMS_COMMUNICATION,
		                                 SERVER_KNOBS->ENCRYPT_PROXY_MAX_DBG_TRACE_LENGTH };
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_key_proxy_serve(port, settings, completion); });
} catch (Error& error) {
	return error;
}
