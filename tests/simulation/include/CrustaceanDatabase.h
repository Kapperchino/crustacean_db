#pragma once
#include "CrustaceanFlow.h"
#include "fdbclient/IClientApi.h"
#include "fdbclient/NativeAPI.actor.h"
#include "fdbclient/ReadYourWrites.h"

class CrustaceanBackupTransaction;

extern "C" {
void crustacean_database_retain(DatabaseContext*);
void crustacean_database_release(DatabaseContext*);
CrustaceanBackupTransaction* crustacean_transaction_begin(DatabaseContext*, int32_t readsItsWrites);
}

CrustaceanBackupTransaction* toBackupTransaction(Transaction*);
CrustaceanBackupTransaction* toBackupTransaction(const Reference<ReadYourWritesTransaction>&);
CrustaceanBackupTransaction* toBackupTransaction(const Reference<ITransaction>&);
CrustaceanBackupTransaction* toBackupTransaction(ReadYourWritesTransaction*);
CrustaceanBackupTransaction* toBackupTransaction(ITransaction*);
Reference<ITransaction> toThreaded(CrustaceanBackupTransaction*);
FDBTransactionOptions::Option crustaceanOption(int32_t privilege);
Transaction& nativeTransaction(CrustaceanBackupTransaction*);
Reference<ReadYourWritesTransaction> toReadYourWrites(CrustaceanBackupTransaction*);
Transaction& toNative(CrustaceanBackupTransaction*);

inline uint64_t encode(const RangeResult& rows) {
	return reinterpret_cast<uint64_t>(new RangeResult(rows));
}

inline DatabaseContext* toCrustacean(const Database& database) {
	return database.getPtr();
}
