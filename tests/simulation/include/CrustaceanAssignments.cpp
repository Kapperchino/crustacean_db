#include "CrustaceanAssignments.h"
#include "fdbclient/Knobs.h"

struct CrustaceanAssignmentHandle {
	int64_t id;
	const CrustaceanKey* name;
};
struct CrustaceanAssignmentRenaming {
	CrustaceanKey from, to;
};
struct CrustaceanAssignmentLimits {
	int64_t tenants;
	int64_t tombstoneVersions;
};
struct CrustaceanAssignmentTerms {
	CrustaceanAssignmentLimits limits;
	int32_t candidates;
	double firstChoiceDelay;
	double availabilityTimeout;
};
struct CrustaceanAssignmentSetting {
	CrustaceanKey name;
	const CrustaceanKey* value;
};
struct CrustaceanAssignmentId {
	uint64_t part[2];
};

extern "C" {
uint64_t crustacean_assignments_create(CrustaceanAssignmentDesk*,
                                       CrustaceanKey tenant,
                                       CrustaceanTenantPlacement,
                                       CrustaceanAssignmentTerms,
                                       CrustaceanCompletion);
uint64_t crustacean_assignments_configure(CrustaceanAssignmentDesk*,
                                          CrustaceanKey name,
                                          CrustaceanItems<CrustaceanAssignmentSetting>,
                                          CrustaceanCapacityRule,
                                          CrustaceanCompletion);
uint64_t crustacean_assignments_lock(CrustaceanAssignmentDesk*,
                                     CrustaceanKey name,
                                     uint8_t latch,
                                     CrustaceanAssignmentId,
                                     CrustaceanCompletion);
uint64_t crustacean_assignments_rename(CrustaceanAssignmentDesk*,
                                       CrustaceanAssignmentRenaming,
                                       CrustaceanAssignmentLimits,
                                       CrustaceanCompletion);
uint64_t crustacean_assignments_remove(CrustaceanAssignmentDesk*,
                                       CrustaceanAssignmentHandle,
                                       CrustaceanAssignmentLimits,
                                       CrustaceanCompletion);
uint64_t crustacean_assignments_find(CrustaceanBackupTransaction*,
                                     CrustaceanAssignmentHandle,
                                     CrustaceanTenancyManner,
                                     CrustaceanCompletion);
uint64_t crustacean_assignments_group(CrustaceanBackupTransaction*,
                                      CrustaceanKey name,
                                      CrustaceanTenancyManner,
                                      CrustaceanCompletion);

void crustacean_assignments_drop(CrustaceanAssignmentDesk* desk) {
	delete desk;
}
CrustaceanBackupTransaction* crustacean_assignments_begin(CrustaceanAssignmentDesk* desk) {
	return desk->begin();
}
CrustaceanNeighbor* crustacean_assignments_neighbor(CrustaceanAssignmentDesk* desk, CrustaceanKey connectionString) {
	return desk->neighbor(toRef(connectionString));
}
CrustaceanAssignmentId crustacean_assignments_unique_id() {
	const UID drawn = deterministicRandom()->randomUniqueID();
	return { { drawn.first(), drawn.second() } };
}
void crustacean_neighbor_drop(CrustaceanNeighbor* neighbor) {
	delete neighbor;
}
CrustaceanOperation* crustacean_neighbor_open(CrustaceanNeighbor* neighbor) {
	return toOperation(guarded([&] { return neighbor->open(); }));
}
CrustaceanBackupTransaction* crustacean_neighbor_begin(CrustaceanNeighbor* neighbor) {
	return neighbor->begin();
}
}

namespace {

CrustaceanAssignmentLimits assignmentLimits() {
	return { CLIENT_KNOBS->MAX_TENANTS_PER_CLUSTER,
		     CLIENT_KNOBS->TENANT_TOMBSTONE_CLEANUP_INTERVAL * CLIENT_KNOBS->VERSIONS_PER_SECOND };
}

} // namespace

Future<Void> crustaceanAssignTenant(CrustaceanAssignmentDesk* desk, const Value& tenant, CrustaceanTenantPlacement placement) {
	const CrustaceanAssignmentTerms terms{ assignmentLimits(),
		                                   CLIENT_KNOBS->METACLUSTER_ASSIGNMENT_CLUSTERS_TO_CHECK,
		                                   CLIENT_KNOBS->METACLUSTER_ASSIGNMENT_FIRST_CHOICE_DELAY,
		                                   CLIENT_KNOBS->METACLUSTER_ASSIGNMENT_AVAILABILITY_TIMEOUT };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_assignments_create(desk, toCrustacean(tenant), placement, terms, completion);
	});
}

Future<Void> crustaceanConfigureAssigned(CrustaceanAssignmentDesk* desk,
                                         TenantNameRef name,
                                         const CrustaceanTenantSettings& parameters,
                                         CrustaceanCapacityRule rule) {
	std::vector<CrustaceanKey> values;
	values.reserve(parameters.size());
	std::vector<CrustaceanAssignmentSetting> settings;
	for (const auto& [parameter, value] : parameters) {
		values.push_back(toCrustacean(value.orDefault(Value())));
		settings.push_back({ toCrustacean(parameter), value.present() ? &values.back() : nullptr });
	}
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_assignments_configure(
		    desk, toCrustacean(name), { settings.data(), settings.size() }, rule, completion);
	});
}

Future<Void> crustaceanLockAssigned(CrustaceanAssignmentDesk* desk,
                                    TenantNameRef name,
                                    TenantAPI::TenantLockState state,
                                    UID lockId) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_assignments_lock(
		    desk, toCrustacean(name), uint8_t(state), { { lockId.first(), lockId.second() } }, completion);
	});
}

Future<Void> crustaceanRenameAssigned(CrustaceanAssignmentDesk* desk, TenantNameRef oldName, TenantNameRef newName) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_assignments_rename(
		    desk, { toCrustacean(oldName), toCrustacean(newName) }, assignmentLimits(), completion);
	});
}

Future<Void> crustaceanDeleteAssigned(CrustaceanAssignmentDesk* desk, const CrustaceanTenantHandle& tenant) {
	const CrustaceanKey name = toCrustacean(tenant.name.orDefault(TenantName()));
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_assignments_remove(
		    desk, { tenant.id, tenant.name.present() ? &name : nullptr }, assignmentLimits(), completion);
	});
}

Future<Value> crustaceanAssignedTenant(CrustaceanBackupTransaction* transaction,
                                       const CrustaceanTenantHandle& tenant,
                                       CrustaceanTenancyManner manner) {
	const CrustaceanKey name = toCrustacean(tenant.name.orDefault(TenantName()));
	return CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		return crustacean_assignments_find(
		    transaction, { tenant.id, tenant.name.present() ? &name : nullptr }, manner, completion);
	});
}

Future<Value> crustaceanAssignedGroup(CrustaceanBackupTransaction* transaction,
                                      TenantGroupNameRef name,
                                      CrustaceanTenancyManner manner) {
	return CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		return crustacean_assignments_group(transaction, toCrustacean(name), manner, completion);
	});
}
