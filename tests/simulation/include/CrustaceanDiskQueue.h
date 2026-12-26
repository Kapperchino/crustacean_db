#pragma once
#include "CrustaceanFlow.h"
#include "fdbserver/IDiskQueue.h"
#include "fdbserver/Knobs.h"

struct CrustaceanQueue;
struct CrustaceanQueueOptions {
	CrustaceanKey stem, extension;
	uint64_t id[2];
	int64_t extensionBytes, shrinkBytes, longestTruncate, hardLimit, removalStep, alarmingSize;
	double removalInterval;
	uint16_t version;
};
extern "C" {
CrustaceanQueue* crustacean_queue_open(CrustaceanQueueOptions,
                                       Promise<Void>* failed,
                                       Promise<Void>* stopped,
                                       Future<Void>* watch);
void crustacean_queue_close(CrustaceanQueue*, int32_t destroy);
uint64_t crustacean_queue_initialize(const CrustaceanQueue*, int64_t recoverAt, CrustaceanCompletion);
uint64_t crustacean_queue_read_next(const CrustaceanQueue*, size_t bytes, CrustaceanCompletion);
uint64_t crustacean_queue_read(const CrustaceanQueue*,
                               int64_t start,
                               int64_t end,
                               int32_t checkHashes,
                               CrustaceanCompletion);
uint64_t crustacean_queue_commit(const CrustaceanQueue*, CrustaceanCompletion);
int64_t crustacean_queue_push(const CrustaceanQueue*, CrustaceanKey contents);
void crustacean_queue_pop(const CrustaceanQueue*, int64_t to);
int64_t crustacean_queue_next_read(const CrustaceanQueue*);
int64_t crustacean_queue_next_push(const CrustaceanQueue*);
int64_t crustacean_queue_commit_overhead(const CrustaceanQueue*);
int64_t crustacean_queue_stored(const CrustaceanQueue*);
}

class CrustaceanDiskQueue final : public IDiskQueue {
public:
	CrustaceanDiskQueue(const std::string& basename,
	                    const std::string& extension,
	                    UID id,
	                    DiskQueueVersion version,
	                    int64_t fileSizeWarningLimit)
	  : basename(basename), onError(delayed(failed.getFuture())),
	    onStopped(stopped.getFuture()),
	    queue(crustacean_queue_open({ toCrustacean(StringRef(basename)),
	                                  toCrustacean(StringRef(extension)),
	                                  { id.first(), id.second() },
	                                  SERVER_KNOBS->DISK_QUEUE_FILE_EXTENSION_BYTES,
	                                  SERVER_KNOBS->DISK_QUEUE_FILE_SHRINK_BYTES,
	                                  SERVER_KNOBS->DISK_QUEUE_MAX_TRUNCATE_BYTES,
	                                  SERVER_KNOBS->TLOG_HARD_LIMIT_BYTES,
	                                  FLOW_KNOBS->INCREMENTAL_DELETE_TRUNCATE_AMOUNT,
	                                  fileSizeWarningLimit,
	                                  FLOW_KNOBS->INCREMENTAL_DELETE_INTERVAL,
	                                  uint16_t(version) },
	                                new Promise<Void>(failed),
	                                new Promise<Void>(stopped),
	                                new Future<Void>(onError))) {}

	const CrustaceanQueue* handle() const { return queue; }

	Future<Void> getError() const override { return onError; }
	Future<Void> onClosed() const override { return onStopped; }
	void dispose() override { finish(1); }
	void close() override { finish(0); }

	Future<bool> initializeRecovery(location recoverAt) override {
		return CrustaceanActor<bool>::run([&](CrustaceanCompletion completion) {
			return crustacean_queue_initialize(queue, recoverAt.lo, completion);
		});
	}
	Future<Standalone<StringRef>> readNext(int bytes) override {
		return CrustaceanActor<Standalone<StringRef>>::run([&](CrustaceanCompletion completion) {
			return crustacean_queue_read_next(queue, bytes, completion);
		});
	}
	Future<Standalone<StringRef>> read(location start, location end, CheckHashes checkHashes) override {
		return CrustaceanActor<Standalone<StringRef>>::run([&](CrustaceanCompletion completion) {
			return crustacean_queue_read(queue, start.lo, end.lo, bool(checkHashes), completion);
		});
	}
	Future<Void> commit() override {
		return CrustaceanActor<Void>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_queue_commit(queue, completion); });
	}

	location getNextReadLocation() const override { return crustacean_queue_next_read(queue); }
	location getNextPushLocation() const override { return crustacean_queue_next_push(queue); }
	location push(StringRef contents) override { return crustacean_queue_push(queue, toCrustacean(contents)); }
	void pop(location upTo) override {
		ASSERT(!upTo.hi);
		crustacean_queue_pop(queue, upTo.lo);
	}
	int getCommitOverhead() const override { return crustacean_queue_commit_overhead(queue); }
	StorageBytes getStorageBytes() const override {
		int64_t free, total;
		g_network->getDiskBytes(parentDirectory(basename), free, total);
		return StorageBytes(free, total, crustacean_queue_stored(queue), free);
	}

private:
	void finish(int32_t destroy) {
		crustacean_queue_close(queue, destroy);
		delete this;
	}

	const std::string basename;
	Promise<Void> failed, stopped;
	Future<Void> onError, onStopped;
	CrustaceanQueue* queue;
};
