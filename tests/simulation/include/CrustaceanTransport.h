#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanWorkerAddress.h"
#include "fdbrpc/FlowTransport.h"
#include "fdbrpc/IPAllowList.h"
#include "flow/IThreadPool.h"
#include "flow/TDMetric.actor.h"

struct CrustaceanNetwork;

class TransportData {
public:
	TransportData(uint64_t id, int reserved, const IPAllowList* allowList);
	~TransportData();

	void initMetrics();
	void setAddresses(const NetworkAddressList&);
	void applyPublicKeySet(StringRef keys);

	const uint64_t id;
	NetworkAddressList addresses;
	Standalone<StringRef> spelledAddress;
	std::vector<Future<Void>> listeners;
	std::unordered_map<NetworkAddress, Reference<Peer>> peers;
	std::map<NetworkAddress, std::pair<uint64_t, double>> strangers;
	Reference<AsyncVar<bool>> degraded;
	IPAllowList allowList;
	Reference<IThreadPool> connectionLog;
	std::unordered_map<Standalone<StringRef>, PublicKey> publicKeys;
	Future<Void> publicKeyFileWatch;
	Int64MetricHandle bytesSent, packetsReceived, packetsGenerated;
	Int64MetricHandle established, closedWithError, closedWithoutError;
	std::vector<std::unique_ptr<NetworkMessageReceiver>> receivers;
	CrustaceanNetwork* network;
};

Future<Void> crustaceanWatchPublicKeys(const std::string& path, TransportData*);
