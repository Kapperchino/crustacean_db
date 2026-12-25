#include "CrustaceanDatabase.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/ReadYourWrites.h"
#include "flow/ThreadHelper.actor.h"
#include "flow/actorcompiler.h"

class CrustaceanBackupTransaction {
public:
	virtual ~CrustaceanBackupTransaction() {}
	virtual void setOption(FDBTransactionOptions::Option) = 0;
	virtual Future<Optional<Value>> get(const Key&) = 0;
	virtual Future<RangeResult> getRange(const KeyRange&, int limit) = 0;
	virtual Future<Version> getReadVersion() = 0;
	virtual Future<Void> watch(const Key&) = 0;
	virtual void set(KeyRef, ValueRef) = 0;
	virtual void add(KeyRef, ValueRef) = 0;
	virtual void clear(KeyRangeRef) = 0;
	virtual void addReadConflictRange(KeyRangeRef) = 0;
	virtual void addWriteConflictRange(KeyRangeRef) = 0;
	virtual Future<Void> commit() = 0;
	virtual Future<Void> onError(const Error&) = 0;
	virtual void reset() = 0;
};


namespace {

Future<Void> watchKey(Transaction& transaction, const Key& key) {
	return transaction.watch(makeReference<Watch>(key));
}
Future<Void> watchKey(ReadYourWritesTransaction& transaction, const Key& key) {
	return transaction.watch(key);
}

template <class T>
class Begun final : public CrustaceanBackupTransaction {
public:
	explicit Begun(const Database& database) : transaction(new T(database)) {}

	void setOption(FDBTransactionOptions::Option option) override { transaction->setOption(option); }
	Future<Optional<Value>> get(const Key& key) override { return transaction->get(key); }
	Future<RangeResult> getRange(const KeyRange& range, int limit) override {
		return transaction->getRange(range, limit);
	}
	Future<Version> getReadVersion() override { return transaction->getReadVersion(); }
	Future<Void> watch(const Key& key) override { return watchKey(*transaction, key); }
	void set(KeyRef key, ValueRef value) override { transaction->set(key, value); }
	void add(KeyRef key, ValueRef amount) override { transaction->atomicOp(key, amount, MutationRef::AddValue); }
	void clear(KeyRangeRef range) override { transaction->clear(range); }
	void addReadConflictRange(KeyRangeRef range) override { transaction->addReadConflictRange(range); }
	void addWriteConflictRange(KeyRangeRef range) override { transaction->addWriteConflictRange(range); }
	Future<Void> commit() override { return transaction->commit(); }
	Future<Void> onError(const Error& error) override { return transaction->onError(error); }
	void reset() override { transaction->reset(); }

private:
	std::unique_ptr<T> transaction;
};

Optional<Value> copied(const Optional<Value>& value) {
	return value.present() ? Optional<Value>(Value(value.get().contents())) : Optional<Value>();
}

KeyRange toRange(const CrustaceanSpan& span) {
	return KeyRange(KeyRangeRef(toRef(span.begin), toRef(span.end)));
}

} // namespace

struct CrustaceanBackupRow {
	CrustaceanKey key, value;
};

extern "C" {

void crustacean_database_retain(DatabaseContext* database) {
	database->addref();
}
void crustacean_database_release(DatabaseContext* database) {
	database->delref();
}

CrustaceanBackupTransaction* crustacean_transaction_begin(DatabaseContext* context, int32_t readsItsWrites) {
	Database database(Reference<DatabaseContext>::addRef(context));
	return readsItsWrites ? static_cast<CrustaceanBackupTransaction*>(new Begun<ReadYourWritesTransaction>(database))
	                      : new Begun<Transaction>(database);
}
void crustacean_transaction_discard_unbound() {
	ReadYourWritesTransaction unbound;
}
void crustacean_transaction_end(CrustaceanBackupTransaction* transaction) {
	delete transaction;
}
CrustaceanOutcome crustacean_transaction_claim(CrustaceanBackupTransaction* transaction, int32_t privilege) {
	constexpr FDBTransactionOptions::Option options[] = { FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE,
		                                                  FDBTransactionOptions::ACCESS_SYSTEM_KEYS,
		                                                  FDBTransactionOptions::LOCK_AWARE };
	return attempted([&] { transaction->setOption(options[privilege]); });
}
CrustaceanOperation* crustacean_transaction_get(CrustaceanBackupTransaction* transaction, CrustaceanKey key) {
	return toOperation(guarded([&] { return transaction->get(Key(toRef(key))); }));
}
CrustaceanOperation* crustacean_transaction_property(CrustaceanBackupTransaction* transaction, CrustaceanKey key) {
	return toOperation(guarded([&] {
		Future<Optional<Value>> stored = transaction->get(Key(toRef(key)));
		return holdWhile(stored, map(safeThreadFutureToFuture(stored), &copied));
	}));
}
CrustaceanOperation* crustacean_transaction_scan(CrustaceanBackupTransaction* transaction, CrustaceanSpan span, int32_t rows) {
	return toOperation(guarded([&] { return transaction->getRange(toRange(span), rows); }));
}
CrustaceanOperation* crustacean_transaction_read_version(CrustaceanBackupTransaction* transaction) {
	return toOperation(guarded([&] { return transaction->getReadVersion(); }));
}
CrustaceanOperation* crustacean_transaction_watch(CrustaceanBackupTransaction* transaction, CrustaceanKey key) {
	return toOperation(guarded([&] { return transaction->watch(Key(toRef(key))); }));
}
CrustaceanOutcome crustacean_transaction_set(CrustaceanBackupTransaction* transaction, CrustaceanKey key, CrustaceanKey value) {
	return attempted([&] { transaction->set(toRef(key), toRef(value)); });
}
CrustaceanOutcome crustacean_transaction_add(CrustaceanBackupTransaction* transaction, CrustaceanKey key, int64_t amount) {
	return attempted([&] { transaction->add(toRef(key), BinaryWriter::toValue(amount, Unversioned())); });
}
CrustaceanOutcome crustacean_transaction_clear(CrustaceanBackupTransaction* transaction, CrustaceanSpan span) {
	return attempted([&] { transaction->clear(toRange(span)); });
}
CrustaceanOutcome crustacean_transaction_guard_reads(CrustaceanBackupTransaction* transaction, CrustaceanSpan span) {
	return attempted([&] { transaction->addReadConflictRange(toRange(span)); });
}
CrustaceanOutcome crustacean_transaction_guard_writes(CrustaceanBackupTransaction* transaction, CrustaceanSpan span) {
	return attempted([&] { transaction->addWriteConflictRange(toRange(span)); });
}
CrustaceanOperation* crustacean_transaction_commit(CrustaceanBackupTransaction* transaction) {
	return toOperation(guarded([&] { return transaction->commit(); }));
}
CrustaceanOperation* crustacean_transaction_recover(CrustaceanBackupTransaction* transaction, CrustaceanOutcome outcome) {
	return toOperation(guarded([&] { return transaction->onError(toError(outcome)); }));
}
CrustaceanOutcome crustacean_transaction_reset(CrustaceanBackupTransaction* transaction) {
	return attempted([&] { transaction->reset(); });
}

size_t crustacean_rows_count(const RangeResult* rows) {
	return rows->size();
}
int32_t crustacean_rows_more(const RangeResult* rows) {
	return rows->more;
}
CrustaceanBackupRow crustacean_rows_at(const RangeResult* rows, size_t index) {
	const KeyValueRef& row = (*rows)[index];
	return { toCrustacean(row.key), toCrustacean(row.value) };
}
void crustacean_rows_drop(RangeResult* rows) {
	delete rows;
}
}
