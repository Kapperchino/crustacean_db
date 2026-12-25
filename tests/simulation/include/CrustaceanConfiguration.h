#pragma once
#include <array>
#include "CrustaceanMessages.h"
#include "fdbclient/ConfigTransactionInterface.h"
#include "fdbclient/IKnobCollection.h"
#include "fdbrpc/Stats.h"
#include "fdbserver/ConfigBroadcastInterface.h"
#include "fdbserver/ConfigFollowerInterface.h"
#include "fdbserver/LocalConfiguration.h"
#include "fdbserver/OnDemandStore.h"

struct CrustaceanNode;
struct CrustaceanLocal;

struct CrustaceanChanges {
	Standalone<VectorRef<VersionedConfigMutationRef>> mutations;
	Standalone<VectorRef<VersionedConfigCommitAnnotationRef>> annotations;
};

using CrustaceanSnapshot = std::map<ConfigKey, KnobValue>;

template <class T>
void encode(BinaryWriter& writer, const T& field) {
	writer << field;
}
void encode(BinaryWriter&, const KnobValueRef&);
void encode(BinaryWriter&, const ConfigMutationRef&);
void encode(BinaryWriter&, const VectorRef<ConfigMutationRef>&);
void encode(BinaryWriter&, const VectorRef<VersionedConfigMutationRef>&);
void encode(BinaryWriter&, const CrustaceanSnapshot&);

template <class... Fields>
Value toConfiguration(const Fields&... fields) {
	BinaryWriter writer(AssumeVersion(defaultProtocolVersion));
	(encode(writer, fields), ...);
	return writer.toValue();
}

KnobValue readKnob(BinaryReader&);
CrustaceanSnapshot readSnapshot(BinaryReader&);
Standalone<VectorRef<VersionedConfigMutationRef>> readMutations(BinaryReader&);
CrustaceanChanges readChanges(BinaryReader&);

template <>
struct CrustaceanAnswerOf<ConfigTransactionGetReply> {
	static ConfigTransactionGetReply from(BinaryReader&);
};
template <>
struct CrustaceanAnswerOf<ConfigFollowerGetChangesReply> {
	static ConfigFollowerGetChangesReply from(BinaryReader&);
};
template <>
struct CrustaceanAnswerOf<ConfigFollowerGetSnapshotAndChangesReply> {
	static ConfigFollowerGetSnapshotAndChangesReply from(BinaryReader&);
};

struct CrustaceanConfigStation {
	CounterCollection counters{ "ConfigNode" };
	std::array<Counter, 14> tallies{ { Counter("CompactRequests", counters),
		                               Counter("RollbackRequests", counters),
		                               Counter("RollforwardRequests", counters),
		                               Counter("SuccessfulChangeRequests", counters),
		                               Counter("FailedChangeRequests", counters),
		                               Counter("SnapshotRequests", counters),
		                               Counter("GetCommittedVersionRequests", counters),
		                               Counter("LockRequests", counters),
		                               Counter("SuccessfulCommits", counters),
		                               Counter("FailedCommits", counters),
		                               Counter("SetMutations", counters),
		                               Counter("ClearMutations", counters),
		                               Counter("GetValueRequests", counters),
		                               Counter("GetGenerationRequests", counters) } };
};

class CrustaceanConfigNode : NonCopyable {
public:
	explicit CrustaceanConfigNode(const std::string& folder);
	~CrustaceanConfigNode();
	Future<Void> serve(const ConfigBroadcastInterface&,
	                   const ConfigTransactionInterface&,
	                   const ConfigFollowerInterface&);
	Future<Void> serve(const ConfigBroadcastInterface&);
	Future<Void> serve(const ConfigTransactionInterface&);
	Future<Void> serve(const ConfigFollowerInterface&);
	void close() { store.close(); }
	Future<Void> onClosed() { return store.onClosed(); }

private:
	UID id;
	OnDemandStore store;
	CrustaceanConfigStation station;
	Future<Void> logger;
	CrustaceanNode* node;
};

Key crustaceanMutationKey(Version, uint32_t index);
Version crustaceanMutationKeyVersion(KeyRef);

struct CrustaceanReceipts {
	CounterCollection counters{ "LocalConfiguration" };
	std::array<Counter, 3> tallies{ { Counter("Snapshots", counters),
		                              Counter("ChangeRequestsFetched", counters),
		                              Counter("Mutations", counters) } };
};

struct CrustaceanWorkplace {
	std::unique_ptr<IKnobCollection> testKnobs;
	std::unique_ptr<CrustaceanReceipts> receipts;

	IKnobCollection& knobs() const {
		return testKnobs ? *testKnobs : IKnobCollection::getMutableGlobalKnobCollection();
	}
};

class CrustaceanLocalConfiguration : NonCopyable {
public:
	CrustaceanLocalConfiguration(const std::string& dataFolder,
	                             const std::string& configPath,
	                             const std::map<std::string, std::string>& manualKnobOverrides,
	                             IsTest);
	~CrustaceanLocalConfiguration();
	FlowKnobs const& getFlowKnobs() const { return workplace.knobs().getFlowKnobs(); }
	ClientKnobs const& getClientKnobs() const { return workplace.knobs().getClientKnobs(); }
	ServerKnobs const& getServerKnobs() const { return workplace.knobs().getServerKnobs(); }
	TestKnobs const& getTestKnobs() const { return workplace.knobs().getTestKnobs(); }
	UID getID() const { return id; }
	Future<Void> initialize();
	Future<Void> consume(const ConfigBroadcastInterface&);
	Future<Void> addChanges(Standalone<VectorRef<VersionedConfigMutationRef>>, Version mostRecent, double restartDelay);
	Version getLastSeenVersion() const;
	ConfigClassSet configClassSet() const;
	void close() { store.close(); }
	Future<Void> onClosed() { return store.onClosed(); }

private:
	UID id;
	OnDemandStore store;
	CrustaceanWorkplace workplace;
	CrustaceanLocal* local;
	Future<Void> logger;
};

void crustaceanTryConfiguration(const std::string& configPath,
                                const std::map<std::string, std::string>& manualKnobOverrides);
void crustaceanTryOverride(KeyRef knobName, const KnobValueRef&);
