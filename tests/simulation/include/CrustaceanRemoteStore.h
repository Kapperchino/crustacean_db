#pragma once
#include "CrustaceanChore.h"

enum class CrustaceanRemoteCall : uint32_t {
	Read,
	Set,
	Clear,
	Commit,
	ReadPrefix,
	ReadRange,
	Measure,
	Error,
	Closure,
	Dispose,
	Close
};
struct CrustaceanRemotePatience {
	double longestLaunch, checkInterval;
};

struct CrustaceanRemoteRelay : NonCopyable {
	virtual ~CrustaceanRemoteRelay() {}
	virtual CrustaceanOperation* result() const = 0;
	virtual void deliver() const = 0;
	virtual void refuse(const Error& error) const = 0;
};

template <class T>
struct CrustaceanRemoteRelayOf final : CrustaceanRemoteRelay {
	CrustaceanRemoteRelayOf(const ReplyPromise<T>& reply, const Future<T>& pending) : reply(reply), pending(pending) {}

	const ReplyPromise<T> reply;
	const Future<T> pending;

	CrustaceanOperation* result() const override { return awaited(success(pending)); }
	void deliver() const override { reply.send(pending.get()); }
	void refuse(const Error& error) const override { reply.sendError(error); }
};

struct CrustaceanRemoteCommit : NonCopyable {
	CrustaceanRemoteCommit(const IKVSCommitRequest& request, IKeyValueStore* store, const Future<Void>& closed)
	  : request(request), store(store), closed(closed) {}

	const IKVSCommitRequest request;
	IKeyValueStore* const store;
	const Future<Void> closed;
};

extern "C" {
uint64_t crustacean_remote_store_hold(struct CrustaceanRemoteStore*, CrustaceanCompletion);
uint64_t crustacean_remote_relay_hold(CrustaceanRemoteRelay*, CrustaceanCompletion);
void crustacean_remote_commit_conclude(CrustaceanRemoteCommit*);
uint64_t crustacean_remote_process_hold(struct CrustaceanRemoteProcess*, CrustaceanCompletion);
uint64_t crustacean_remote_launch_hold(struct CrustaceanRemoteLaunch*, CrustaceanCompletion);
uint64_t crustacean_remote_watch_hold(struct CrustaceanRemoteWatch*, CrustaceanRemotePatience, CrustaceanCompletion);
uint64_t crustacean_remote_closure_hold(struct CrustaceanRemoteClosure*, CrustaceanCompletion);
}

struct CrustaceanRemoteStore : NonCopyable {
	CrustaceanRemoteStore(const OpenKVStoreRequest& request, const IKVSInterface& interf)
	  : request(request), interf(interf), id(this->interf.id()), store(openKVStore(request.storeType,
	                                                                               request.filename,
	                                                                               request.logID,
	                                                                               request.memoryLimit,
	                                                                               request.checkChecksums,
	                                                                               request.checkIntegrity)),
	    guard(store, id) {
		TraceEvent(SevDebug, "RemoteKVStoreInitializing").detail("UID", id);
	}

	const OpenKVStoreRequest request;
	IKVSInterface interf;
	UID id;
	IKeyValueStore* const store;
	ActorCollection actors{ false };
	AfterReturn guard;
	Promise<Void> onClosed;

	Optional<IKVSGetValueRequest> read;
	Optional<IKVSSetRequest> setting;
	Optional<IKVSClearRequest> clearing;
	Optional<IKVSCommitRequest> commit;
	Optional<IKVSReadValuePrefixRequest> prefix;
	Optional<IKVSReadRangeRequest> range;
	Optional<IKVSGetStorageByteRequest> measurement;
	Optional<IKVSGetErrorRequest> error;
	Optional<IKVSOnClosedRequest> closure;
	Optional<IKVSDisposeRequest> disposal;
	Optional<IKVSCloseRequest> closing;

	template <class Request>
	static Request taken(Optional<Request>& slot) {
		return std::exchange(slot, Optional<Request>()).get();
	}
	template <class T>
	void relay(const ReplyPromise<T>& reply, const Future<T>& pending) {
		actors.add(CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_remote_relay_hold(new CrustaceanRemoteRelayOf<T>(reply, pending), completion);
		}));
	}

	CrustaceanOperation* listen(CrustaceanRemoteCall call) {
		switch (call) {
		case CrustaceanRemoteCall::Read:
			return new CrustaceanIncoming<IKVSGetValueRequest>(interf.getValue.getFuture(), read);
		case CrustaceanRemoteCall::Set:
			return new CrustaceanIncoming<IKVSSetRequest>(interf.set.getFuture(), setting);
		case CrustaceanRemoteCall::Clear:
			return new CrustaceanIncoming<IKVSClearRequest>(interf.clear.getFuture(), clearing);
		case CrustaceanRemoteCall::Commit:
			return new CrustaceanIncoming<IKVSCommitRequest>(interf.commit.getFuture(), commit);
		case CrustaceanRemoteCall::ReadPrefix:
			return new CrustaceanIncoming<IKVSReadValuePrefixRequest>(interf.readValuePrefix.getFuture(), prefix);
		case CrustaceanRemoteCall::ReadRange:
			return new CrustaceanIncoming<IKVSReadRangeRequest>(interf.readRange.getFuture(), range);
		case CrustaceanRemoteCall::Measure:
			return new CrustaceanIncoming<IKVSGetStorageByteRequest>(interf.getStorageBytes.getFuture(), measurement);
		case CrustaceanRemoteCall::Error:
			return new CrustaceanIncoming<IKVSGetErrorRequest>(interf.getError.getFuture(), error);
		case CrustaceanRemoteCall::Closure:
			return new CrustaceanIncoming<IKVSOnClosedRequest>(interf.onClosed.getFuture(), closure);
		case CrustaceanRemoteCall::Dispose:
			return new CrustaceanIncoming<IKVSDisposeRequest>(interf.dispose.getFuture(), disposal);
		case CrustaceanRemoteCall::Close:
			return new CrustaceanIncoming<IKVSCloseRequest>(interf.close.getFuture(), closing);
		}
		UNREACHABLE();
	}

	void answer(CrustaceanRemoteCall call) {
		switch (call) {
		case CrustaceanRemoteCall::Read: {
			const IKVSGetValueRequest asked = taken(read);
			relay(asked.reply, store->readValue(asked.key, asked.options));
			break;
		}
		case CrustaceanRemoteCall::Set:
			store->set(taken(setting).keyValue);
			break;
		case CrustaceanRemoteCall::Clear:
			store->clear(taken(clearing).range);
			break;
		case CrustaceanRemoteCall::Commit:
			crustacean_remote_commit_conclude(new CrustaceanRemoteCommit(taken(commit), store, onClosed.getFuture()));
			break;
		case CrustaceanRemoteCall::ReadPrefix: {
			const IKVSReadValuePrefixRequest asked = taken(prefix);
			relay(asked.reply, store->readValuePrefix(asked.key, asked.maxLength, asked.options));
			break;
		}
		case CrustaceanRemoteCall::ReadRange: {
			const IKVSReadRangeRequest asked = taken(range);
			relay(asked.reply,
			      fmap([](const RangeResult& result) { return IKVSReadRangeReply(result); },
			           store->readRange(asked.keys, asked.rowLimit, asked.byteLimit, asked.options)));
			break;
		}
		case CrustaceanRemoteCall::Measure:
			taken(measurement).reply.send(store->getStorageBytes());
			break;
		case CrustaceanRemoteCall::Error:
			relay(taken(error).reply, store->getError());
			break;
		case CrustaceanRemoteCall::Closure:
			forwardPromise(taken(closure).reply, store->onClosed());
			break;
		case CrustaceanRemoteCall::Dispose:
			TraceEvent(SevDebug, "RemoteIKVSDisposeReceivedRequest").detail("UID", id);
			store->dispose();
			guard.invalidate();
			break;
		case CrustaceanRemoteCall::Close:
			TraceEvent(SevDebug, "RemoteIKVSCloseReceivedRequest").detail("UID", id);
			store->close();
			guard.invalidate();
		}
	}
};

struct CrustaceanRemoteProcess : NonCopyable {
	CrustaceanRemoteProcess(RemoteIKeyValueStore* self, const Promise<Void>& ready) : self(self), ready(ready) {}

	RemoteIKeyValueStore* const self;
	const Promise<Void> ready;
	FlowProcessInterface processInterface;
	Future<int> process;
	Optional<FlowProcessRegistrationRequest> registration;

	void start() {
		const Endpoint endpoint = processInterface.registerProcess.getEndpoint();
		const std::vector<std::string> arguments = {
			"bin/fdbserver",
			"-r",
			"flowprocess",
			"-C",
			SERVER_KNOBS->CONN_FILE,
			"--logdir",
			SERVER_KNOBS->LOG_DIRECTORY,
			"--trace-format",
			getTraceFormatExtension(),
			"-p",
			g_network->getLocalAddress().ip.toString() + ":0",
			"--process-name",
			KeyValueStoreProcess::_name.toString(),
			"--process-endpoint",
			format("%s,%lu,%lu",
			       endpoint.addresses.address.toString().c_str(),
			       endpoint.token.first(),
			       endpoint.token.second())
		};
		process = spawnProcess(abspath(getExecPath()), arguments, -1.0, false, 0.01, self);
	}
};

struct CrustaceanRemoteLaunch : NonCopyable {
	CrustaceanRemoteLaunch(RemoteIKeyValueStore* self, const OpenKVStoreRequest& request)
	  : self(self), request(request) {}

	RemoteIKeyValueStore* const self;
	const OpenKVStoreRequest request;
	Future<Void> ready;
	Future<IKVSInterface> opened;

	void begin() {
		TraceEvent(SevInfo, "WaitingOnFlowProcess").detail("StoreType", request.storeType).log();
		const Promise<Void> readiness;
		self->returnCode = CrustaceanActor<int>::run([&](CrustaceanCompletion completion) {
			return crustacean_remote_process_hold(new CrustaceanRemoteProcess(self, readiness), completion);
		});
		ready = readiness.getFuture();
	}
	CrustaceanOperation* open() {
		opened = self->kvsProcess.openKVStore.getReply(request);
		return awaited(success(opened));
	}
	void adopt() const {
		TraceEvent(SevInfo, "IKVSInterfaceReceived").detail("UID", opened.get().id());
		self->interf = opened.get();
		self->interf.storeType = request.storeType;
	}
};

struct CrustaceanRemoteWatch : NonCopyable {
	CrustaceanRemoteWatch(const RemoteIKeyValueStore* self, const Future<int>& ended) : self(self), ended(ended) {}

	const RemoteIKeyValueStore* const self;
	const Future<int> ended;
	Future<ErrorOr<Void>> failure;
	NetworkAddress child;
};

struct CrustaceanRemoteClosure : NonCopyable {
	explicit CrustaceanRemoteClosure(const RemoteIKeyValueStore* self) : self(self) {}

	const RemoteIKeyValueStore* const self;
};

extern "C" {
void crustacean_remote_store_drop(CrustaceanRemoteStore* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_remote_store_open(CrustaceanRemoteStore* desk) {
	return awaited(desk->store->init());
}
void crustacean_remote_store_introduce(CrustaceanRemoteStore* desk) {
	desk->request.reply.send(desk->interf);
	TraceEvent(SevInfo, "RemoteKVStoreInitialized").detail("IKVSInterfaceUID", desk->id);
}
CrustaceanOperation* crustacean_remote_store_listen(CrustaceanRemoteStore* desk, CrustaceanRemoteCall call) {
	return desk->listen(call);
}
CrustaceanOutcome crustacean_remote_store_answer(CrustaceanRemoteStore* desk, CrustaceanRemoteCall call) {
	return attempted([&] { desk->answer(call); });
}
void crustacean_remote_store_announce_closure(CrustaceanRemoteStore* desk) {
	desk->onClosed.send(Void());
}
void crustacean_remote_store_report_cancellation(CrustaceanRemoteStore* desk) {
	TraceEvent(SevInfo, "RemoteKVStoreCancelled").detail("UID", desk->id).backtrace();
}
void crustacean_remote_store_report_failure(CrustaceanRemoteStore* desk, CrustaceanOutcome fault) {
	TraceEvent(SevError, "RemoteKVStoreError").error(toError(fault)).detail("UID", desk->id).backtrace();
}

void crustacean_remote_relay_drop(CrustaceanRemoteRelay* relay) {
	delete relay;
}
CrustaceanOperation* crustacean_remote_relay_result(CrustaceanRemoteRelay* relay) {
	return relay->result();
}
void crustacean_remote_relay_deliver(CrustaceanRemoteRelay* relay) {
	relay->deliver();
}
void crustacean_remote_relay_refuse(CrustaceanRemoteRelay* relay, CrustaceanOutcome fault) {
	const Error error = toError(fault);
	TraceEvent(SevDebug, "CancellableForwardPromiseError").errorUnsuppressed(error).backtrace();
	relay->refuse(error.code() == error_code_actor_cancelled ? remote_kvs_cancelled() : error);
}

void crustacean_remote_commit_drop(CrustaceanRemoteCommit* commit) {
	delete commit;
}
CrustaceanOperation* crustacean_remote_commit_closure(CrustaceanRemoteCommit* commit) {
	return awaited(commit->closed);
}
CrustaceanOperation* crustacean_remote_commit_write(CrustaceanRemoteCommit* commit) {
	return awaited(guarded([&]() -> Future<Void> { return commit->store->commit(commit->request.sequential); }));
}
void crustacean_remote_commit_deliver(CrustaceanRemoteCommit* commit) {
	commit->request.reply.send(IKVSCommitReply(commit->store->getStorageBytes()));
}
void crustacean_remote_commit_withdraw(CrustaceanRemoteCommit* commit) {
	commit->request.reply.sendError(remote_kvs_cancelled());
}
void crustacean_remote_commit_refuse(CrustaceanRemoteCommit* commit, CrustaceanOutcome fault) {
	const Error error = toError(fault);
	TraceEvent(SevDebug, "RemoteKVSCommitReplyError").errorUnsuppressed(error);
	commit->request.reply.sendError(error.code() == error_code_actor_cancelled ? remote_kvs_cancelled() : error);
}

void crustacean_remote_process_drop(CrustaceanRemoteProcess* desk) {
	delete desk;
}
void crustacean_remote_process_start(CrustaceanRemoteProcess* desk) {
	desk->start();
}
CrustaceanOperation* crustacean_remote_process_registration(CrustaceanRemoteProcess* desk) {
	return new CrustaceanIncoming<FlowProcessRegistrationRequest>(
	    desk->processInterface.registerProcess.getFuture(), desk->registration);
}
CrustaceanOperation* crustacean_remote_process_exit(CrustaceanRemoteProcess* desk) {
	return awaited(desk->process);
}
void crustacean_remote_process_adopt(CrustaceanRemoteProcess* desk) {
	desk->self->consumeInterface(desk->registration.get().flowProcessInterface);
	desk->ready.send(Void());
}

void crustacean_remote_launch_drop(CrustaceanRemoteLaunch* desk) {
	delete desk;
}
void crustacean_remote_launch_begin(CrustaceanRemoteLaunch* desk) {
	desk->begin();
}
CrustaceanOperation* crustacean_remote_launch_readiness(CrustaceanRemoteLaunch* desk) {
	return awaited(desk->ready);
}
CrustaceanOperation* crustacean_remote_launch_open(CrustaceanRemoteLaunch* desk) {
	return desk->open();
}
void crustacean_remote_launch_adopt(CrustaceanRemoteLaunch* desk) {
	desk->adopt();
}

void crustacean_remote_watch_drop(CrustaceanRemoteWatch* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_remote_watch_launched(CrustaceanRemoteWatch* desk) {
	return awaited(desk->self->initialized);
}
void crustacean_remote_watch_ask(CrustaceanRemoteWatch* desk) {
	desk->failure = errorOr(desk->self->interf.getError.getReply(IKVSGetErrorRequest{}));
	desk->child = desk->self->interf.getError.getEndpoint().getPrimaryAddress();
}
CrustaceanOperation* crustacean_remote_watch_error(CrustaceanRemoteWatch* desk) {
	return awaited(success(desk->failure));
}
CrustaceanOutcome crustacean_remote_watch_answer(CrustaceanRemoteWatch* desk) {
	return attempted([&] {
		const ErrorOr<Void> answer = desk->failure.get();
		TraceEvent(SevDebug, "RemoteIKVSGetError")
		    .errorUnsuppressed(answer.isError() ? answer.getError() : success())
		    .backtrace();
		answer.get();
	});
}
CrustaceanOperation* crustacean_remote_watch_exit(CrustaceanRemoteWatch* desk) {
	return awaited(desk->ended);
}
int32_t crustacean_remote_watch_is_failed(CrustaceanRemoteWatch* desk) {
	return IFailureMonitor::failureMonitor().getState(desk->child).isFailed();
}
void crustacean_remote_watch_report_slow(CrustaceanRemoteWatch*) {
	TraceEvent(SevError, "RemoteIKVSInitTooLong")
	    .detail("TimeLimit", SERVER_KNOBS->REMOTE_KV_STORE_MAX_INIT_DURATION);
}
void crustacean_remote_watch_report_exit(CrustaceanRemoteWatch*, int32_t code) {
	TraceEvent(code != 0 ? SevError : SevInfo, "SpawnedProcessDied").detail("Res", code);
}
void crustacean_remote_watch_report_stuck(CrustaceanRemoteWatch*) {
	TraceEvent(SevError, "RemoteKVStoreConnectionStuck").log();
}

void crustacean_remote_closure_drop(CrustaceanRemoteClosure* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_remote_closure_launched(CrustaceanRemoteClosure* desk) {
	return awaited(desk->self->initialized);
}
CrustaceanOperation* crustacean_remote_closure_closed(CrustaceanRemoteClosure* desk) {
	return awaited(desk->self->interf.onClosed.getReply(IKVSOnClosedRequest{}));
}
void crustacean_remote_closure_report_closed(CrustaceanRemoteClosure*) {
	TraceEvent(SevDebug, "RemoteIKVSOnCloseImplOnClosedFinished");
}
void crustacean_remote_closure_report_failure(CrustaceanRemoteClosure*, CrustaceanOutcome fault) {
	TraceEvent(SevInfo, "RemoteIKVSOnCloseImplError").errorUnsuppressed(toError(fault)).backtrace();
}
}

Future<Void> runIKVS(OpenKVStoreRequest const& request, IKVSInterface const& interf) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_remote_store_hold(new CrustaceanRemoteStore(request, interf), completion);
	});
}

class CrustaceanRemoteOpenings final : public CrustaceanChore {
public:
	enum Call : size_t { Request, Result, Calls };

	explicit CrustaceanRemoteOpenings(KeyValueStoreProcess* self) : self(self) {
		TraceEvent("WaitingForOpenKVStoreRequest").log();
	}

	CrustaceanOperation* listen(size_t call) override {
		return call == Request ? new CrustaceanIncoming<OpenKVStoreRequest>(self->kvsIf.openKVStore.getFuture(), request)
		                       : awaited(success(errorOr(actors.getResult())));
	}
	bool answer(size_t call) override { return call == Request ? open() : conclude(); }

private:
	bool open() {
		TraceEvent("OpenKVStoreRequestReceived").log();
		actors.add(runIKVS(std::exchange(request, Optional<OpenKVStoreRequest>()).get(), IKVSInterface()));
		return true;
	}
	bool conclude() {
		const Future<Void> result = actors.getResult();
		if (result.isError()) {
			TraceEvent("KeyValueStoreProcessRunActorError").errorUnsuppressed(result.getError());
			throw result.getError();
		}
		TraceEvent("KeyValueStoreProcessFinished").log();
		return false;
	}

	KeyValueStoreProcess* const self;
	ActorCollection actors{ true };
	Optional<OpenKVStoreRequest> request;
};

Future<Void> KeyValueStoreProcess::run() {
	return crustaceanServe(new CrustaceanRemoteOpenings(this), CrustaceanRemoteOpenings::Calls);
}

Future<Void> RemoteIKeyValueStore::getError() const {
	const CrustaceanRemotePatience patience{ SERVER_KNOBS->REMOTE_KV_STORE_MAX_INIT_DURATION,
		                                     static_cast<double>(FLOW_KNOBS->FAILURE_DETECTION_DELAY) };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_remote_watch_hold(new CrustaceanRemoteWatch(this, returnCode), patience, completion);
	});
}
Future<Void> RemoteIKeyValueStore::onClosed() const {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_remote_closure_hold(new CrustaceanRemoteClosure(this), completion);
	});
}
Future<Void> RemoteIKeyValueStore::commit(bool sequential) {
	return map(interf.commit.getReply(IKVSCommitRequest{ sequential, ReplyPromise<IKVSCommitReply>() }),
	           [this](const IKVSCommitReply& reply) {
		           storageBytes = reply.storeBytes;
		           return Void();
	           });
}
Future<Optional<Value>> RemoteIKeyValueStore::readValue(KeyRef key, Optional<ReadOptions> options) {
	return interf.getValue.getReply(IKVSGetValueRequest{ key, options, ReplyPromise<Optional<Value>>() });
}

IKeyValueStore* openRemoteKVStore(KeyValueStoreType storeType,
                                  std::string const& filename,
                                  UID logID,
                                  int64_t memoryLimit,
                                  bool checkChecksums,
                                  bool checkIntegrity) {
	const auto store = new RemoteIKeyValueStore();
	const OpenKVStoreRequest request(storeType, filename, logID, memoryLimit, checkChecksums, checkIntegrity);
	store->initialized = CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_remote_launch_hold(new CrustaceanRemoteLaunch(store, request), completion);
	});
	return store;
}
