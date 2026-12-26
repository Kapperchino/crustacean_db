#include "CrustaceanTenantBook.h"
#include "fdbclient/Knobs.h"

struct CrustaceanTenancyHandle {
	int64_t id;
	const CrustaceanKey* name;
};
struct CrustaceanTenancySpan {
	CrustaceanKey begin, end;
	int32_t rows;
};
struct CrustaceanTenancyRenaming {
	CrustaceanKey from, to;
};
struct CrustaceanTenancyLimits {
	int64_t tenants;
	int64_t tombstoneVersions;
};
struct CrustaceanTenancyLock {
	uint64_t part[2];
};

extern "C" {
uint64_t crustacean_tenancy_kind(CrustaceanBackupTransaction*, CrustaceanCompletion);
uint64_t crustacean_tenancy_confirm(CrustaceanBackupTransaction*, int32_t kind, CrustaceanCompletion);
uint64_t crustacean_tenancy_find(CrustaceanBackupTransaction*,
                                 CrustaceanTenancyHandle,
                                 CrustaceanTenancyManner,
                                 CrustaceanCompletion);
uint64_t crustacean_tenancy_next_id(CrustaceanBackupTransaction*, CrustaceanCompletion);
uint64_t crustacean_tenancy_create(CrustaceanBackupTransaction*,
                                   CrustaceanKey entry,
                                   int32_t kind,
                                   CrustaceanTenancyLimits,
                                   CrustaceanCompletion);
uint64_t crustacean_tenancy_create_tenant(CrustaceanBackupTransaction*,
                                          CrustaceanKey entry,
                                          int32_t kind,
                                          CrustaceanTenancyLimits,
                                          CrustaceanCompletion);
uint64_t crustacean_tenancy_remove(CrustaceanBackupTransaction*,
                                   int64_t id,
                                   int32_t kind,
                                   CrustaceanTenancyLimits,
                                   CrustaceanCompletion);
uint64_t crustacean_tenancy_remove_tenant(CrustaceanBackupTransaction*,
                                          CrustaceanKey name,
                                          const int64_t* id,
                                          int32_t kind,
                                          CrustaceanTenancyLimits,
                                          CrustaceanCompletion);
uint64_t crustacean_tenancy_configure(CrustaceanBackupTransaction*,
                                      CrustaceanKey original,
                                      CrustaceanKey updated,
                                      CrustaceanCompletion);
uint64_t crustacean_tenancy_change_lock(CrustaceanBackupTransaction*,
                                        int64_t tenant,
                                        uint8_t latch,
                                        CrustaceanTenancyLock,
                                        CrustaceanCompletion);
uint64_t crustacean_tenancy_rename(CrustaceanBackupTransaction*,
                                   CrustaceanTenancyRenaming,
                                   const int64_t* id,
                                   const int64_t* revision,
                                   CrustaceanTenancyLimits,
                                   CrustaceanCompletion);
uint64_t crustacean_tenancy_rename_tenant(CrustaceanBackupTransaction*,
                                          CrustaceanTenancyRenaming,
                                          const int64_t* id,
                                          CrustaceanTenancyLimits,
                                          CrustaceanCompletion);
uint64_t crustacean_tenancy_names(CrustaceanBackupTransaction*,
                                  CrustaceanTenancySpan,
                                  CrustaceanTenancyManner,
                                  CrustaceanCompletion);
uint64_t crustacean_tenancy_tenants(CrustaceanBackupTransaction*,
                                    CrustaceanTenancySpan,
                                    CrustaceanTenancyManner,
                                    CrustaceanCompletion);
uint64_t crustacean_tenancy_group(CrustaceanBackupTransaction*,
                                  CrustaceanKey name,
                                  CrustaceanTenancyManner,
                                  CrustaceanCompletion);
uint64_t crustacean_tenancy_groups(CrustaceanBackupTransaction*,
                                   CrustaceanTenancySpan,
                                   CrustaceanTenancyManner,
                                   CrustaceanCompletion);
}

namespace {

CrustaceanTenancyLimits limits() {
	return { CLIENT_KNOBS->MAX_TENANTS_PER_CLUSTER,
		     CLIENT_KNOBS->TENANT_TOMBSTONE_CLEANUP_INTERVAL * CLIENT_KNOBS->VERSIONS_PER_SECOND };
}

CrustaceanTenancySpan toSpan(StringRef begin, StringRef end, int limit) {
	return { toCrustacean(begin), toCrustacean(end), limit };
}

const int64_t* perhaps(const Optional<int64_t>& number) {
	return number.present() ? &number.get() : nullptr;
}

template <class Entry>
Optional<Entry> decoded(const Value& entry) {
	return entry.empty() ? Optional<Entry>() : Optional<Entry>(Entry::decode(entry));
}

template <class Row, class Read>
std::vector<Row> rowsOf(const Value& packed, Read read) {
	BinaryReader reader(packed, AssumeVersion(defaultProtocolVersion));
	std::vector<Row> rows;
	while (!reader.empty()) {
		rows.push_back(read(reader));
	}
	return rows;
}

Value nextText(BinaryReader& reader) {
	Value text;
	reader >> text;
	return text;
}

} // namespace

Future<ClusterType> crustaceanClusterType(CrustaceanBackupTransaction* transaction) {
	return map(CrustaceanActor<int>::run(
	               [&](CrustaceanCompletion completion) { return crustacean_tenancy_kind(transaction, completion); }),
	           [](const int& kind) { return ClusterType(kind); });
}

Future<Void> crustaceanConfirmCluster(CrustaceanBackupTransaction* transaction, ClusterType type) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_tenancy_confirm(transaction, int32_t(type), completion);
	});
}

Future<Optional<TenantMapEntry>> crustaceanTenant(CrustaceanBackupTransaction* transaction,
                                                  const CrustaceanTenantHandle& handle,
                                                  CrustaceanTenancyManner manner) {
	const CrustaceanKey name = toCrustacean(handle.name.orDefault(TenantName()));
	return map(CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		           return crustacean_tenancy_find(
		               transaction, { handle.id, handle.name.present() ? &name : nullptr }, manner, completion);
	           }),
	           &decoded<TenantMapEntry>);
}

Future<int64_t> crustaceanNextTenantId(CrustaceanBackupTransaction* transaction) {
	return CrustaceanActor<int64_t>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_tenancy_next_id(transaction, completion); });
}

Future<CrustaceanTenantCreation> crustaceanCreate(CrustaceanBackupTransaction* transaction,
                                                  const TenantMapEntry& entry,
                                                  ClusterType type) {
	const Value newcomer = entry.encode();
	return map(CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		           return crustacean_tenancy_create(
		               transaction, toCrustacean(newcomer), int32_t(type), limits(), completion);
	           }),
	           [](const Value& created) {
		           return CrustaceanTenantCreation{ decoded<TenantMapEntry>(created.substr(1)), created[0] != 0 };
	           });
}

Future<Optional<TenantMapEntry>> crustaceanCreateTenant(CrustaceanBackupTransaction* transaction,
                                                        const TenantMapEntry& entry,
                                                        ClusterType type) {
	const Value newcomer = entry.encode();
	return map(CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		           return crustacean_tenancy_create_tenant(
		               transaction, toCrustacean(newcomer), int32_t(type), limits(), completion);
	           }),
	           &decoded<TenantMapEntry>);
}

Future<Void> crustaceanDelete(CrustaceanBackupTransaction* transaction, int64_t tenantId, ClusterType type) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_tenancy_remove(transaction, tenantId, int32_t(type), limits(), completion);
	});
}

Future<Void> crustaceanDeleteTenant(CrustaceanBackupTransaction* transaction,
                                    TenantNameRef name,
                                    const Optional<int64_t>& tenantId,
                                    ClusterType type) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_tenancy_remove_tenant(
		    transaction, toCrustacean(name), perhaps(tenantId), int32_t(type), limits(), completion);
	});
}

Future<Void> crustaceanConfigure(CrustaceanBackupTransaction* transaction,
                                 const TenantMapEntry& original,
                                 const TenantMapEntry& updated) {
	const Value before = original.encode(), after = updated.encode();
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_tenancy_configure(transaction, toCrustacean(before), toCrustacean(after), completion);
	});
}

Future<Void> crustaceanChangeLock(CrustaceanBackupTransaction* transaction,
                                  int64_t tenantId,
                                  TenantAPI::TenantLockState state,
                                  UID lockId) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_tenancy_change_lock(
		    transaction, tenantId, uint8_t(state), { { lockId.first(), lockId.second() } }, completion);
	});
}

Future<Void> crustaceanRename(CrustaceanBackupTransaction* transaction,
                              TenantNameRef oldName,
                              TenantNameRef newName,
                              const Optional<int64_t>& tenantId,
                              const Optional<int64_t>& configurationSequenceNum) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_tenancy_rename(transaction,
		                                 { toCrustacean(oldName), toCrustacean(newName) },
		                                 perhaps(tenantId),
		                                 perhaps(configurationSequenceNum),
		                                 limits(),
		                                 completion);
	});
}

Future<Void> crustaceanRenameTenant(CrustaceanBackupTransaction* transaction,
                                    TenantNameRef oldName,
                                    TenantNameRef newName,
                                    const Optional<int64_t>& tenantId) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_tenancy_rename_tenant(transaction,
		                                        { toCrustacean(oldName), toCrustacean(newName) },
		                                        perhaps(tenantId),
		                                        limits(),
		                                        completion);
	});
}

Future<CrustaceanTenantNames> crustaceanTenantNames(CrustaceanBackupTransaction* transaction,
                                                    TenantNameRef begin,
                                                    TenantNameRef end,
                                                    int limit,
                                                    CrustaceanTenancyManner manner) {
	return map(CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		           return crustacean_tenancy_names(transaction, toSpan(begin, end, limit), manner, completion);
	           }),
	           [](const Value& packed) {
		           return rowsOf<std::pair<TenantName, int64_t>>(packed, [](BinaryReader& reader) {
			           const TenantName name = nextText(reader);
			           int64_t id;
			           reader >> id;
			           return std::make_pair(name, id);
		           });
	           });
}

Future<CrustaceanTenantEntries> crustaceanTenantEntries(CrustaceanBackupTransaction* transaction,
                                                        TenantNameRef begin,
                                                        TenantNameRef end,
                                                        int limit,
                                                        CrustaceanTenancyManner manner) {
	return map(CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		           return crustacean_tenancy_tenants(transaction, toSpan(begin, end, limit), manner, completion);
	           }),
	           [](const Value& packed) {
		           return rowsOf<std::pair<TenantName, TenantMapEntry>>(packed, [](BinaryReader& reader) {
			           const TenantMapEntry entry = TenantMapEntry::decode(nextText(reader));
			           return std::make_pair(entry.tenantName, entry);
		           });
	           });
}

Future<Optional<TenantGroupEntry>> crustaceanTenantGroup(CrustaceanBackupTransaction* transaction,
                                                         TenantGroupNameRef name,
                                                         CrustaceanTenancyManner manner) {
	return map(CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		           return crustacean_tenancy_group(transaction, toCrustacean(name), manner, completion);
	           }),
	           &decoded<TenantGroupEntry>);
}

Future<CrustaceanTenantGroups> crustaceanTenantGroups(CrustaceanBackupTransaction* transaction,
                                                      TenantGroupNameRef begin,
                                                      TenantGroupNameRef end,
                                                      int limit,
                                                      CrustaceanTenancyManner manner) {
	return map(CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		           return crustacean_tenancy_groups(transaction, toSpan(begin, end, limit), manner, completion);
	           }),
	           [](const Value& packed) {
		           return rowsOf<std::pair<TenantGroupName, TenantGroupEntry>>(packed, [](BinaryReader& reader) {
			           const TenantGroupName name = nextText(reader);
			           return std::make_pair(name, TenantGroupEntry::decode(nextText(reader)));
		           });
	           });
}
