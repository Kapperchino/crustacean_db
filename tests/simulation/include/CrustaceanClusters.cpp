#include "CrustaceanClusters.h"
#include "fdbclient/Knobs.h"

struct CrustaceanClusterSpan {
	CrustaceanKey begin, end;
	int32_t rows;
};
struct CrustaceanClusterExtract {
	CrustaceanKey begin, end;
	int32_t rows;
	int32_t skipped;
};
struct CrustaceanClusterRevision {
	CrustaceanKey name, previous;
	const CrustaceanKey *updated, *connectionString;
};

extern "C" {
uint64_t crustacean_clusters_find(CrustaceanBackupTransaction*,
                                  CrustaceanKey name,
                                  CrustaceanTenancyManner,
                                  CrustaceanCompletion);
uint64_t crustacean_clusters_list(CrustaceanBackupTransaction*,
                                  CrustaceanClusterSpan,
                                  CrustaceanTenancyManner,
                                  CrustaceanCompletion);
CrustaceanOutcome crustacean_clusters_revise(CrustaceanBackupTransaction*, CrustaceanClusterRevision);
uint64_t crustacean_clusters_tenant_names(CrustaceanBackupTransaction*, CrustaceanClusterExtract, CrustaceanCompletion);
uint64_t crustacean_clusters_tenants(CrustaceanBackupTransaction*,
                                     CrustaceanClusterExtract,
                                     CrustaceanItems<int32_t> stages,
                                     CrustaceanCompletion);
uint64_t crustacean_clusters_groups(CrustaceanBackupTransaction*,
                                    CrustaceanClusterSpan,
                                    CrustaceanTenancyManner,
                                    CrustaceanCompletion);
uint64_t crustacean_clusters_measure(DatabaseContext*, CrustaceanClusterSpan, CrustaceanCompletion);
}

namespace {

using namespace metacluster;

Value textIn(BinaryReader& reader) {
	Value text;
	reader >> text;
	return text;
}

DataClusterMetadata clusterIn(BinaryReader& reader) {
	const DataClusterEntry entry = DataClusterEntry::decode(textIn(reader));
	return DataClusterMetadata(entry, ClusterConnectionString(textIn(reader).toString()));
}

template <class Rows, class Read>
Rows allRows(const Value& packed, Read read) {
	BinaryReader reader(packed, AssumeVersion(defaultProtocolVersion));
	Rows rows;
	while (!reader.empty()) {
		rows.insert(rows.end(), read(reader));
	}
	return rows;
}

} // namespace

Future<Optional<DataClusterMetadata>> crustaceanCluster(CrustaceanBackupTransaction* transaction,
                                                        ClusterNameRef name,
                                                        CrustaceanTenancyManner manner) {
	return map(CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		           return crustacean_clusters_find(transaction, toCrustacean(name), manner, completion);
	           }),
	           [](const Value& packed) {
		           BinaryReader reader(packed, AssumeVersion(defaultProtocolVersion));
		           return reader.empty() ? Optional<DataClusterMetadata>()
		                                 : Optional<DataClusterMetadata>(clusterIn(reader));
	           });
}

Future<CrustaceanKnownClusters> crustaceanClusters(CrustaceanBackupTransaction* transaction,
                                                   ClusterNameRef begin,
                                                   ClusterNameRef end,
                                                   int limit,
                                                   CrustaceanTenancyManner manner) {
	return map(CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		           return crustacean_clusters_list(
		               transaction, { toCrustacean(begin), toCrustacean(end), limit }, manner, completion);
	           }),
	           [](const Value& packed) {
		           return allRows<CrustaceanKnownClusters>(packed, [](BinaryReader& reader) {
			           const ClusterName name = textIn(reader);
			           return std::make_pair(name, clusterIn(reader));
		           });
	           });
}

void crustaceanReviseCluster(CrustaceanBackupTransaction* transaction,
                             ClusterNameRef name,
                             const DataClusterEntry& previous,
                             const Optional<ClusterConnectionString>& connectionString,
                             const Optional<DataClusterEntry>& updated) {
	const Value before = previous.encode();
	const Value after = updated.present() ? updated.get().encode() : Value();
	const std::string text = connectionString.present() ? connectionString.get().toString() : std::string();
	const CrustaceanKey entry = toCrustacean(after), connection = toCrustacean(StringRef(text));
	demand(crustacean_clusters_revise(transaction,
	                                  { toCrustacean(name),
	                                    toCrustacean(before),
	                                    updated.present() ? &entry : nullptr,
	                                    connectionString.present() ? &connection : nullptr }));
}

Future<CrustaceanTenantNames> crustaceanAssignedNames(CrustaceanBackupTransaction* transaction,
                                                      TenantNameRef begin,
                                                      TenantNameRef end,
                                                      int limit,
                                                      int offset) {
	return map(CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		           return crustacean_clusters_tenant_names(
		               transaction, { toCrustacean(begin), toCrustacean(end), limit, offset }, completion);
	           }),
	           [](const Value& packed) {
		           return allRows<CrustaceanTenantNames>(packed, [](BinaryReader& reader) {
			           const TenantName name = textIn(reader);
			           int64_t id;
			           reader >> id;
			           return std::make_pair(name, id);
		           });
	           });
}

Future<CrustaceanAssignedEntries> crustaceanAssignedEntries(CrustaceanBackupTransaction* transaction,
                                                            TenantNameRef begin,
                                                            TenantNameRef end,
                                                            int limit,
                                                            int offset,
                                                            const std::vector<TenantState>& stages) {
	std::vector<int32_t> numbers;
	for (TenantState stage : stages) {
		numbers.push_back(int32_t(stage));
	}
	return map(CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		           return crustacean_clusters_tenants(transaction,
		                                              { toCrustacean(begin), toCrustacean(end), limit, offset },
		                                              { numbers.data(), numbers.size() },
		                                              completion);
	           }),
	           [](const Value& packed) {
		           return allRows<CrustaceanAssignedEntries>(packed, [](BinaryReader& reader) {
			           const MetaclusterTenantMapEntry entry = MetaclusterTenantMapEntry::decode(textIn(reader));
			           return std::make_pair(entry.tenantName, entry);
		           });
	           });
}

Future<CrustaceanAssignedGroups> crustaceanAssignedGroups(CrustaceanBackupTransaction* transaction,
                                                          TenantGroupNameRef begin,
                                                          TenantGroupNameRef end,
                                                          int limit,
                                                          CrustaceanTenancyManner manner) {
	return map(CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		           return crustacean_clusters_groups(
		               transaction, { toCrustacean(begin), toCrustacean(end), limit }, manner, completion);
	           }),
	           [](const Value& packed) {
		           return allRows<CrustaceanAssignedGroups>(packed, [](BinaryReader& reader) {
			           const TenantGroupName name = textIn(reader);
			           return std::make_pair(name, MetaclusterTenantGroupEntry::decode(textIn(reader)));
		           });
	           });
}

Future<MetaclusterMetrics> crustaceanMetaclusterMetrics(Database database) {
	const CrustaceanClusterSpan everyCluster{ toCrustacean(""_sr),
		                                      toCrustacean("\xff"_sr),
		                                      CLIENT_KNOBS->MAX_DATA_CLUSTERS };
	return map(CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		           return crustacean_clusters_measure(
		               database.getReference().extractPtr(), everyCluster, completion);
	           }),
	           [](const Value& packed) {
		           BinaryReader reader(packed, AssumeVersion(defaultProtocolVersion));
		           MetaclusterMetrics metrics;
		           reader >> metrics.numTenants >> metrics.numDataClusters >> metrics.tenantGroupCapacity >>
		               metrics.tenantGroupsAllocated;
		           return metrics;
	           });
}

Future<MetaclusterMetrics> MetaclusterMetrics::getMetaclusterMetrics(Database db) {
	return crustaceanMetaclusterMetrics(db);
}
