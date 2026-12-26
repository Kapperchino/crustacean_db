#pragma once
#include "CrustaceanTenantBook.h"
#include <map>

enum class CrustaceanTenantPlacement : int32_t { Requested, Automatic };
enum class CrustaceanCapacityRule : int32_t { Binding, Waived };

class CrustaceanNeighbor {
public:
	virtual ~CrustaceanNeighbor() {}
	virtual Future<Void> open() = 0;
	virtual CrustaceanBackupTransaction* begin() = 0;
};

class CrustaceanAssignmentDesk {
public:
	virtual ~CrustaceanAssignmentDesk() {}
	virtual CrustaceanBackupTransaction* begin() = 0;
	virtual CrustaceanNeighbor* neighbor(StringRef connectionString) = 0;
};

using CrustaceanTenantSettings = std::map<Standalone<StringRef>, Optional<Value>>;

Future<Void> crustaceanAssignTenant(CrustaceanAssignmentDesk*, const Value& tenant, CrustaceanTenantPlacement);
Future<Void> crustaceanConfigureAssigned(CrustaceanAssignmentDesk*,
                                         TenantNameRef,
                                         const CrustaceanTenantSettings&,
                                         CrustaceanCapacityRule);
Future<Void> crustaceanLockAssigned(CrustaceanAssignmentDesk*, TenantNameRef, TenantAPI::TenantLockState, UID lockId);
Future<Void> crustaceanRenameAssigned(CrustaceanAssignmentDesk*, TenantNameRef oldName, TenantNameRef newName);
Future<Void> crustaceanDeleteAssigned(CrustaceanAssignmentDesk*, const CrustaceanTenantHandle&);
Future<Value> crustaceanAssignedTenant(CrustaceanBackupTransaction*,
                                       const CrustaceanTenantHandle&,
                                       CrustaceanTenancyManner);
Future<Value> crustaceanAssignedGroup(CrustaceanBackupTransaction*, TenantGroupNameRef, CrustaceanTenancyManner);
