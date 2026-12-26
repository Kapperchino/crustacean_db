#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbclient/NativeAPI.actor.h"

class CrustaceanFragmentDesk {
public:
	virtual ~CrustaceanFragmentDesk() {}
	virtual Future<std::vector<KeyRange>> locate(KeyRangeRef keys) = 0;
	virtual void prepare(size_t shard, KeyRangeRef keys) = 0;
	virtual void begin() = 0;
	virtual std::vector<int32_t> failedReplicas() = 0;
	virtual Future<Void> awaitReplica() = 0;
	virtual Future<Void> replaced() = 0;
	virtual void open(size_t replica) = 0;
	virtual Future<Void> drained() = 0;
	virtual CrustaceanOperation* next() = 0;
	virtual void countReply() = 0;
	virtual RangeResult& accept(int32_t ended) = 0;
	virtual RangeResult& accepted() = 0;
	virtual void send() = 0;
	virtual void finish() = 0;
	virtual void fail(const Error&) = 0;
	virtual void tellTwin(const Error&) = 0;
	virtual void forget(KeyRangeRef keys) = 0;
	virtual Future<Void> waitOut() = 0;
};

class CrustaceanStreamDesk {
public:
	virtual ~CrustaceanStreamDesk() {}
	virtual Future<Void> start() = 0;
	virtual Future<Key> resolveBegin() = 0;
	virtual Future<Key> resolveEnd() = 0;
	virtual void claim(KeyRef begin, KeyRef end) = 0;
	virtual Future<KeyRange> locate(KeyRef key) = 0;
	virtual Future<Standalone<VectorRef<KeyRef>>> split(KeyRangeRef keys) = 0;
	virtual Future<CrustaceanFragmentDesk*> fragment() = 0;
	virtual Future<Void> finish() = 0;
};

Future<Void> crustaceanStreamRange(CrustaceanStreamDesk*, Reverse);
