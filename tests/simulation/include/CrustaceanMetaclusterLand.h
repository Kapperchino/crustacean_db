#pragma once
#include "CrustaceanAssignments.h"
#include "metacluster/MetaclusterTypes.h"
#include "metacluster/MetaclusterUtil.actor.h"

class CrustaceanOpenedNeighbor final : public CrustaceanNeighbor {
public:
	explicit CrustaceanOpenedNeighbor(StringRef connectionString) : connectionString(connectionString.toString()) {}

	Future<Void> open() override { return store(database, metacluster::util::openDatabase(connectionString)); }
	CrustaceanBackupTransaction* begin() override { return toBackupTransaction(database->createTransaction()); }

private:
	const ClusterConnectionString connectionString;
	Reference<IDatabase> database;
};

template <class DB>
class CrustaceanMetaclusterLand final : public CrustaceanAssignmentDesk {
public:
	explicit CrustaceanMetaclusterLand(Reference<DB> management) : management(management) {}

	CrustaceanBackupTransaction* begin() override { return toBackupTransaction(management->createTransaction()); }
	CrustaceanNeighbor* neighbor(StringRef connectionString) override {
		return new CrustaceanOpenedNeighbor(connectionString);
	}

private:
	const Reference<DB> management;
};

template <class Entry>
Optional<Entry> crustaceanStored(const Value& entry) {
	return entry.empty() ? Optional<Entry>() : Optional<Entry>(Entry::decode(entry));
}
