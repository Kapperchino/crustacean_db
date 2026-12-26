#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbclient/FDBTypes.h"
#include <string>
#include <utility>
#include <vector>

class CrustaceanClientProfilingDesk {
public:
	virtual ~CrustaceanClientProfilingDesk() {}
	virtual Future<Void> refresh() = 0;
	virtual double rest() = 0;
	virtual std::vector<std::pair<std::string, BinaryWriter>>& reports() = 0;
	virtual std::pair<int64_t, std::string> slicing() = 0;
	virtual int64_t capacity() = 0;
	virtual void forgetReports() = 0;
	virtual Future<Void> configured() = 0;
	virtual bool lot() = 0;
	virtual int64_t mostKept() = 0;
	virtual void begin() = 0;
	virtual void put(KeyRef key, ValueRef value) = 0;
	virtual void count(int64_t bytes) = 0;
	virtual Future<Void> commit() = 0;
	virtual Future<Void> recover(const Error&) = 0;
	virtual void lament(const Error&, size_t bytes) = 0;
	virtual void giveUp(const Error&) = 0;
	virtual void announceTrim() = 0;
	virtual Future<Void> readTotal() = 0;
	virtual Optional<int64_t> total() = 0;
	virtual Future<Void> readOldest(int64_t bytes) = 0;
	virtual const RangeResult& oldest() = 0;
	virtual void clearOldest(size_t rows, int64_t bytes) = 0;
};

Future<Void> crustaceanUploadProfiles(CrustaceanClientProfilingDesk*, KeyRef prefix, int64_t leastCapacity, int64_t mostRead);
