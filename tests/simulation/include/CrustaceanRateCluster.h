#pragma once
#include "fdbclient/NativeAPI.actor.h"

struct CrustaceanOwnedDatabase;

inline CrustaceanOwnedDatabase* toOwned(const Database& database) {
	return reinterpret_cast<CrustaceanOwnedDatabase*>(new Database(database));
}
