#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanDatabase.h"
#include "CrustaceanFlow.h"

struct CrustaceanMetaclusterStanding {
	const CrustaceanKey *clusterName, *registration, *entry, *connection;
	CrustaceanItems<int32_t> tolerated;
	int32_t open;
	int32_t registered;
};

enum class CrustaceanMetaclusterSide : int32_t { Management, Data };
enum class CrustaceanMetaclusterReception : int32_t { Refused, Accepted };

class CrustaceanMetaclusterDesk {
public:
	virtual ~CrustaceanMetaclusterDesk() {}
	virtual CrustaceanBackupTransaction* begin(CrustaceanMetaclusterSide) = 0;
	virtual CrustaceanMetaclusterStanding standing() = 0;
	virtual void keep(const CrustaceanMetaclusterStanding&) = 0;
	virtual Future<Void> open() = 0;
	virtual Future<Void> work() = 0;
};

Future<Void> crustaceanManage(CrustaceanMetaclusterDesk*);
Future<Void> crustaceanReach(CrustaceanMetaclusterDesk*, CrustaceanMetaclusterReception disconnected, CrustaceanMetaclusterReception mismatched);
Future<Void> crustaceanChoose(CrustaceanMetaclusterDesk*, CrustaceanBackupTransaction*, KeyRef clusterName);
void crustaceanLeave(CrustaceanMetaclusterDesk*);
