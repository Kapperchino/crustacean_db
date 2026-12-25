#include "CrustaceanFlow.h"
#include "CrustaceanLogCursor.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/LogSystemDiskQueueAdapter.h"

struct CrustaceanLogSystem {
	Reference<ILogSystem> logSystem;
	Reference<AsyncVar<PeekTxsInfo>> locale;
};
struct CrustaceanLocale {
	int64_t knownCommitted;
	int32_t primary, secondary;
};
struct CrustaceanTransactionReader;
struct CrustaceanTransactionOptions {
	CrustaceanLogSystem* system;
	int64_t start;
	double firstPatience, laterPatience;
	int32_t blockBytes;
};
struct CrustaceanBlockVisitor {
	void* context;
	void (*visit)(void* context, CrustaceanKey block);
};

extern "C" {
CrustaceanOutcome crustacean_transactions_open(CrustaceanTransactionOptions, CrustaceanTransactionReader**);
void crustacean_transactions_close(CrustaceanTransactionReader*);
uint64_t crustacean_transactions_read_next(const CrustaceanTransactionReader*, int32_t bytes, CrustaceanCompletion);
int64_t crustacean_transactions_next_read(const CrustaceanTransactionReader*);
void crustacean_transactions_push(const CrustaceanTransactionReader*, CrustaceanKey contents);
void crustacean_transactions_pop(const CrustaceanTransactionReader*, int64_t to);
int64_t crustacean_transactions_dispatch(const CrustaceanTransactionReader*, CrustaceanBlockVisitor);
}

LogSystemDiskQueueAdapter::LogSystemDiskQueueAdapter(Reference<ILogSystem> logSystem,
                                                     Reference<AsyncVar<PeekTxsInfo>> peekLocality,
                                                     Version txsPoppedVersion,
                                                     bool recover)
  : logSystem(recover ? Reference<ILogSystem>() : logSystem), nextCommit(1) {
	CrustaceanTransactionReader* transactions = nullptr;
	demand(crustacean_transactions_open({ recover ? new CrustaceanLogSystem{ logSystem, peekLocality } : nullptr,
	                                   txsPoppedVersion,
	                                   SERVER_KNOBS->DISK_QUEUE_ADAPTER_MIN_SWITCH_TIME,
	                                   SERVER_KNOBS->DISK_QUEUE_ADAPTER_MAX_SWITCH_TIME,
	                                   int32_t(SERVER_KNOBS->LOG_SYSTEM_PUSHED_DATA_BLOCK_SIZE) },
	                                 &transactions));
	crustacean = std::shared_ptr<CrustaceanTransactionReader>(transactions, crustacean_transactions_close);
}

Future<Standalone<StringRef>> LogSystemDiskQueueAdapter::readNext(int bytes) {
	return CrustaceanActor<Standalone<StringRef>>::run([&](CrustaceanCompletion completion) {
		return crustacean_transactions_read_next(crustacean.get(), bytes, completion);
	});
}

IDiskQueue::location LogSystemDiskQueueAdapter::getNextReadLocation() const {
	return IDiskQueue::location(0, crustacean_transactions_next_read(crustacean.get()));
}

IDiskQueue::location LogSystemDiskQueueAdapter::push(StringRef contents) {
	crustacean_transactions_push(crustacean.get(), toCrustacean(contents));
	return IDiskQueue::location(0, nextCommit);
}

void LogSystemDiskQueueAdapter::pop(location upTo) {
	ASSERT(upTo.hi == 0);
	crustacean_transactions_pop(crustacean.get(), upTo.lo);
}

Future<Void> LogSystemDiskQueueAdapter::commit() {
	ASSERT(!commitMessages.empty());
	Promise<CommitMessage> promise = commitMessages.front();
	commitMessages.pop_front();

	CommitMessage message;
	message.popTo = crustacean_transactions_dispatch(
	    crustacean.get(), { &message.messages, [](void* context, CrustaceanKey block) {
		                       auto messages = static_cast<Standalone<VectorRef<VectorRef<uint8_t>>>*>(context);
		                       messages->push_back(messages->arena(), VectorRef<uint8_t>());
		                       messages->back().append(messages->arena(), block.first, int(block.count));
	                       } });
	promise.send(message);
	return message.acknowledge.getFuture();
}

Future<Void> LogSystemDiskQueueAdapter::getError() const {
	return Void();
}

Future<Void> LogSystemDiskQueueAdapter::onClosed() const {
	return Void();
}

void LogSystemDiskQueueAdapter::dispose() {
	delete this;
}

void LogSystemDiskQueueAdapter::close() {
	delete this;
}

Future<LogSystemDiskQueueAdapter::CommitMessage> LogSystemDiskQueueAdapter::getCommitMessage() {
	Promise<CommitMessage> promise;
	commitMessages.push_back(promise);
	return promise.getFuture();
}

LogSystemDiskQueueAdapter* openDiskQueueAdapter(Reference<ILogSystem> logSystem,
                                                Reference<AsyncVar<PeekTxsInfo>> peekLocality,
                                                Version txsPoppedVersion) {
	return new LogSystemDiskQueueAdapter(logSystem, peekLocality, txsPoppedVersion, true);
}

extern "C" {

CrustaceanOutcome crustacean_log_system_end(const CrustaceanLogSystem* system, int64_t* end) {
	return attempted([&]() { *end = system->logSystem->getEnd(); });
}
CrustaceanOutcome crustacean_log_system_peek(const CrustaceanLogSystem* system,
                                             int64_t begin,
                                             int64_t localEnd,
                                             int32_t locality,
                                             int32_t discardPopped) {
	return attempted([&]() {
		return shareCrustaceanCursor(
		    system->logSystem->peekTxs(UID(), begin, int8_t(locality), localEnd, bool(discardPopped)));
	});
}
int32_t crustacean_log_system_locale(const CrustaceanLogSystem* system, CrustaceanLocale* locale) {
	if (system->locale) {
		const PeekTxsInfo& info = system->locale->get();
		*locale = { info.knownCommittedVersion, info.primaryLocality, info.secondaryLocality };
	}
	return bool(system->locale);
}
Future<Void>* crustacean_log_system_change(const CrustaceanLogSystem* system) {
	return system->locale ? new Future<Void>(system->locale->onChange()) : nullptr;
}
void crustacean_log_system_drop(CrustaceanLogSystem* system) {
	delete system;
}
}
